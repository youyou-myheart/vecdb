//go:build fstore && fha

package vector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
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

type segmentCounter struct {
	*fstoreJournalStorage
	segments atomic.Uint64
}

func (s *segmentCounter) Create(ctx context.Context, name string) (blobstate.Writer, error) {
	w, err := s.fstoreJournalStorage.Create(ctx, name)
	if err == nil && strings.Contains(name, "/segment/") {
		s.segments.Add(1)
	}
	return w, err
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
	counted := &segmentCounter{fstoreJournalStorage: storage}
	leader, err := blobstate.Open(counted, blobstate.Options{Authority: d, SegmentBytes: 8192})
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
	startSegments := counted.segments.Load()
	for i := 0; i < 16; i++ {
		id := fmt.Sprintf("blob-only-%d", i)
		if _, err = b.Mutate(ctx, id, Mutation{RequestID: id, Vector: []float64{float64(i), 2}}, false); err != nil {
			t.Fatal(err)
		}
		// Each new segment has exactly one Stage and one Forget. No
		// entry is allowed for a mutation that stays within the segment.
		after, err := d.group.Status(ctx)
		rotations := counted.segments.Load() - startSegments
		if err != nil || after.AppliedLSN != st.AppliedLSN+2*rotations {
			t.Fatal("unexpected directory writes", i, st, after, rotations, err)
		}
	}
	rotations := counted.segments.Load() - startSegments
	if rotations == 0 || rotations >= 16 {
		t.Fatal("need both rotating and non-rotating writes", rotations)
	}
	t.Logf("16 business writes, %d segment rotations, %d allocation records", rotations, 2*rotations)
	if err := leader.Checkpoint(ctx, domain); err != nil {
		t.Fatal(err)
	}
	secondRoot, err := d.Root(ctx, first, domain)
	if err != nil || bytes.Equal(root, secondRoot) {
		t.Fatal("checkpoint root did not move", err)
	}
	// Lose the Create reply just before a checkpoint. A later owner must
	// recover this intent without any KV allocation row and sweep the orphan.
	index := d.Allocations(first)
	orphan := "checkpoint/" + uuid.NewString()
	if err := index.Stage(ctx, domain, orphan); err != nil {
		t.Fatal(err)
	}
	w, err := storage.Create(ctx, orphan)
	if err != nil {
		t.Fatal(err)
	}
	seq := w.ID()
	if err = w.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if rows, err := storage.allocations(domain).ScanAll(ctx, fstore.ScanOptions{Limit: 128}); err != nil || len(rows) != 0 {
		t.Fatal("FHA allocations escaped to KV", rows, err)
	}
	if p, err := index.Pending(ctx, domain); err != nil || len(p) != 1 || p[0] != orphan {
		t.Fatal(p, err)
	}
	if id, err := index.LookupAllocation(ctx, orphan); err != nil || id != seq {
		t.Fatal(id, err)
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
	until := time.Now().Add(5 * time.Second)
	for {
		_, err := client.Do(ctx, fstore.Request{Op: fstore.BlobGet, Key: []byte("vecdb-state/" + orphan)})
		if missingFStore(err) {
			break
		}
		if time.Now().After(until) {
			t.Fatal("unpublished Blob was not swept", seq, err)
		}
		time.Sleep(20 * time.Millisecond)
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

func TestFHAPendingAllocationSnapshotAndFence(t *testing.T) {
	var f, g directoryFSM
	if err := f.Restore(0, nil); err != nil {
		t.Fatal(err)
	}
	owner := directoryOwner{Instance: "pool", Term: blobstate.Term{Owner: "a", Address: "a:1", Slot: 1}}
	apply := func(to *directoryFSM, e directoryEntry) error {
		data, _ := json.Marshal(e)
		return to.Apply(1, data)
	}
	if err := apply(&f, directoryEntry{Owner: owner}); err != nil {
		t.Fatal(err)
	}
	stale := directoryEntry{Owner: owner, Domain: "d", Allocation: "journal/" + uuid.NewString()}
	for _, name := range []string{"journal/x", "../" + uuid.NewString(), "other/" + uuid.NewString()} {
		bad := stale
		bad.Allocation = name
		if !errors.Is(apply(&f, bad), blobstate.ErrCorrupt) {
			t.Fatal(name)
		}
	}
	for _, e := range []directoryEntry{stale, stale, {Owner: owner, Domain: "d", Allocation: uuid.NewString() + "/segment/" + uuid.NewString()}} {
		if err := apply(&f, e); err != nil {
			t.Fatal(err)
		}
	}
	data, err := f.Snapshot(4)
	if err != nil {
		t.Fatal(err)
	}
	if err = g.Restore(4, data); err != nil {
		t.Fatal(err)
	}
	var malformed map[string]any
	if err := json.Unmarshal(data, &malformed); err != nil {
		t.Fatal(err)
	}
	delete(malformed, "Pending")
	partial, _ := json.Marshal(malformed)
	if !errors.Is(g.Restore(4, partial), blobstate.ErrCorrupt) {
		t.Fatal("accepted snapshot without allocation directory")
	}
	if len(g.image.Pending["d"]) != 2 {
		t.Fatal(string(data))
	}
	owner.Term.Slot++
	if err := apply(&g, directoryEntry{Owner: owner}); err != nil {
		t.Fatal(err)
	}
	stale.Forget = true
	if !errors.Is(apply(&g, stale), blobstate.ErrCorrupt) {
		t.Fatal("old owner removed candidate")
	}
	stale.Owner = owner
	for i := 0; i < 2; i++ {
		if err := apply(&g, stale); err != nil {
			t.Fatal(err)
		}
	}
	if len(g.image.Pending["d"]) != 1 {
		t.Fatal("wrong allocation count")
	}
}

func TestJournalRetryOnlyExplicitRejection(t *testing.T) {
	ctx := context.Background()
	transient := &fstore.Error{Category: fstore.Remote, Code: 5}
	attempts := 0
	value, err := retryJournalMeta(ctx, func() (int, error) {
		attempts++
		if attempts == 1 {
			return 0, transient
		}
		return 42, nil
	})
	if err != nil || value != 42 || attempts != 2 {
		t.Fatal(value, attempts, err)
	}
	for _, failure := range []error{&fstore.Error{Category: fstore.Transport, Code: 5}, &fstore.Error{Category: fstore.Remote, Code: 3}, ErrFenced} {
		attempts = 0
		_, err := retryJournalMeta(ctx, func() (int, error) { attempts++; return 0, failure })
		if attempts != 1 || err != failure {
			t.Fatal("ambiguous or permanent error retried", attempts, err)
		}
	}
	stopped, cancel := context.WithCancel(ctx)
	attempts = 0
	_, err = retryJournalMeta(stopped, func() (int, error) { attempts++; cancel(); return 0, transient })
	if attempts != 1 || !errors.Is(err, context.Canceled) {
		t.Fatal(attempts, err)
	}
}
