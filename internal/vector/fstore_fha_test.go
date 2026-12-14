//go:build fstore && fha

package vector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"example.com/vector-storage/internal/blobstate"
	"github.com/google/uuid"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

func TestFHADirectoryFSM(t *testing.T) {
	var f, restored directoryFSM
	if err := f.Restore(0, nil); err != nil {
		t.Fatal(err)
	}
	owner := directoryOwner{Instance: "pool-id", Term: blobstate.Term{Owner: "a", Address: "a:1"}}
	root := blobstate.Root{Format: 1, Epoch: "epoch", Owner: "a", Address: "a:1", Blob: 42}
	apply := func(lsn uint64, c directoryEntry) error {
		data, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		return f.Apply(lsn, data)
	}
	if err := apply(1, directoryEntry{Owner: owner}); err != nil {
		t.Fatal(err)
	}
	cmd := directoryEntry{Owner: owner, Domain: "d", Root: &root}
	if err := apply(2, cmd); err != nil {
		t.Fatal(err)
	}
	next := owner
	next.Term.Slot++
	next.Term.Owner = "b"
	if err := apply(3, directoryEntry{Owner: next}); err != nil {
		t.Fatal(err)
	}
	if err := apply(4, cmd); !errors.Is(err, blobstate.ErrCorrupt) {
		t.Fatal("accepted stale root", err)
	}
	if err := apply(4, directoryEntry{Owner: owner}); !errors.Is(err, blobstate.ErrCorrupt) {
		t.Fatal("accepted old owner", err)
	}
	snapshot, err := f.Snapshot(3)
	if err != nil {
		t.Fatal(err)
	}
	if err = restored.Restore(3, snapshot); err != nil {
		t.Fatal(err)
	}
	if err = restored.Restore(3, []byte("null")); !errors.Is(err, blobstate.ErrCorrupt) {
		t.Fatal(err)
	}
	after, err := restored.Snapshot(3)
	if err != nil || !bytes.Equal(snapshot, after) || restored.image.Roots["d"] != root || *restored.hint.Load() != next {
		t.Fatal("snapshot recovery diverged", string(after), err)
	}
}

// A real leader and a vecdb repository in separate SDK instances. The first
// process in this onebox is the only designated bootstrapper for the Pool.
func TestFStoreFHAJournal(t *testing.T) {
	voters := os.Getenv("FSTORE_TEST_FHA_VOTERS")
	if voters == "" {
		t.Skip("requires isolated FHA onebox")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	name := "fha-" + uuid.NewString()
	old, _ := openTestFStore(t, name)
	if _, err := old.Mutate(ctx, "legacy", Mutation{RequestID: "legacy", Vector: []float64{1, 2}}, false); err != nil {
		t.Fatal(err)
	}
	domain := "vecdb-txn-v1/" + old.Prefix
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	o := FStoreOptions{Master: os.Getenv("FSTORE_TEST_MASTER"), Pool: "vecdb", Bucket: "fha-objects", FHAVoters: voters, FHABootstrap: true, Timeout: 5 * time.Second}
	client, err := fstore.Open(fstore.Options{Master: o.Master, Pool: o.Pool, Timeout: o.Timeout})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	storage := &fstoreJournalStorage{client: client, block: 65536}
	auth, err := newJournalAuthority(o, storage)
	if err != nil {
		t.Fatal(err)
	}
	d := auth.(*fhaDirectory)
	leader, err := blobstate.Open(storage, blobstate.Options{Authority: d, SegmentBytes: 8192})
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	if _, err := leader.Execute(ctx, blobstate.Request{Domain: domain, Op: "read", End: "z", Limit: 1}); err == nil {
		t.Fatal("adopted old KV domain without opt-in")
	}
	d.adopt = true
	o.FHABootstrap = false
	b, _, err := OpenFStore(o, name, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if got, err := b.Get(ctx, "legacy"); err != nil || got.Vector[0] != 1 {
		t.Fatal("lost old root", got, err)
	}
	first, err := d.Current(ctx)
	if err != nil || first.Owner != d.options.NodeID {
		t.Fatal("missing leader", first, err)
	}
	root, err := d.Root(ctx, first, domain)
	if err != nil || !blobstate.ValidRoot(root) {
		t.Fatal(string(root), err)
	}
	marker, err := storage.Root(ctx, domain)
	if err != nil || blobstate.ValidRoot(marker) {
		t.Fatal("KV writer not fenced", err)
	}
	st, err := d.group.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		id := fmt.Sprintf("blob-only-%d", i)
		if _, err = b.Mutate(ctx, id, Mutation{RequestID: id, Vector: []float64{float64(i), 2}}, false); err != nil {
			t.Fatal(err)
		}
	}
	after, err := d.group.Status(ctx)
	if err != nil || after.AppliedLSN != st.AppliedLSN {
		t.Fatal("business writes advanced FHA LSN", st, after, err)
	}
	t.Logf("16 business writes, directory LSN %d -> %d", st.AppliedLSN, after.AppliedLSN)
	if err := leader.Checkpoint(ctx, domain); err != nil {
		t.Fatal(err)
	}
	secondRoot, err := d.Root(ctx, first, domain)
	if err != nil || bytes.Equal(root, secondRoot) {
		t.Fatal("checkpoint root did not move", err)
	}
	if err = d.group.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	steady, err := storage.Root(ctx, domain)
	if err != nil || !bytes.Equal(steady, marker) {
		t.Fatal("KV marker changed", err)
	}
	if _, err = b.Mutate(ctx, "tail", Mutation{RequestID: "tail", Vector: []float64{77, 2}}, false); err != nil {
		t.Fatal(err)
	}
	if err = leader.Close(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"legacy", "blob-only-15", "tail"} {
		if _, err = b.Get(ctx, id); err != nil {
			t.Fatal("takeover", id, err)
		}
	}
	if _, err = b.Mutate(ctx, "after", Mutation{RequestID: "after", Vector: []float64{88, 2}}, false); err != nil {
		t.Fatal(err)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	c, _, err := OpenFStore(o, name, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got, err := c.Get(ctx, "after"); err != nil || got.Vector[0] != 88 {
		t.Fatal("restart", got, err)
	}
	batch, err := c.ReadEvents(ctx, 0, 0, 64)
	if err != nil || batch.Head != 19 || len(batch.Events) != 19 {
		t.Fatal("lost Blob WAL records", batch.Head, len(batch.Events), err)
	}
	legacy := o
	legacy.FHAVoters = ""
	if r, _, err := OpenFStore(legacy, name, 2); err == nil {
		r.Close()
		t.Fatal("legacy owner re-opened bound domain")
	}
}
