//go:build fstore

package vector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"example.com/vector-storage/internal/blobstate"
	"github.com/google/uuid"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

func TestFStoreJournalRecoveryEdges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	namespace := "journal-edges/" + uuid.NewString()
	a, _ := openTestFStore(t, namespace)
	b, _ := openTestFStore(t, namespace)
	tx := mustTx(t, a).(*fstoreTransaction)
	prefix := a.Prefix + "binary/"
	for _, suffix := range []string{"\xff\x01", "\xff\x02"} {
		mustSet(t, tx, []byte(prefix+suffix), []byte(suffix))
	}
	mustCommit(t, tx)
	for _, reverse := range []bool{false, true} {
		req := fstore.Request{Op: fstore.Scan, Key: []byte(prefix), Limit: 1, Reverse: reverse}
		for page := 0; page < 2; page++ {
			res, err := tx.group.Do(ctx, req)
			last := byte(1 + page)
			if reverse {
				last = 3 - last
			}
			if err != nil || len(res.Entries) != 1 || !bytes.Equal(res.Entries[0].Value, []byte{0xff, last}) || res.More != (page == 0) {
				t.Fatal("binary cursor", reverse, page, res, err)
			}
			req.Cursor = res.Cursor
		}
	}
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 100; i++ {
			key := fmt.Sprint(i)
			if _, err := a.Mutate(ctx, key, Mutation{RequestID: "m" + key, Vector: []float64{float64(i), 2}}, false); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	finished := false
	for after := uint64(0); after < 100; {
		batch, err := b.ReadEvents(ctx, after, after+3, 7)
		if err != nil || batch.Head < after || len(batch.Events) != int(min(uint64(3), batch.Head-after)) {
			t.Fatal("inconsistent window", after, batch, err)
		}
		after += uint64(len(batch.Events))
		if len(batch.Events) == 0 {
			if finished {
				t.Fatal("missing acknowledged events", batch.Head)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				finished = true
			case <-time.After(time.Millisecond):
			}
		}
	}
	if !finished {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	prune := mustTx(t, a)
	if err := prune.Delete(a.logKey(1)); err != nil {
		t.Fatal(err)
	}
	mustSet(t, prune, []byte(a.Prefix+"log-floor"), []byte("1"))
	mustCommit(t, prune)
	if _, err := b.ReadEvents(ctx, 0, 0, 8); !errors.Is(err, ErrLogCompacted) {
		t.Fatal("lost floor", err)
	}
	if batch, err := b.ReadEvents(ctx, 1, 4, 8); err != nil || batch.Head != 100 || batch.Floor != 1 || len(batch.Events) != 3 {
		t.Fatal(batch, err)
	}
	// The cut now crosses multiple 64 KiB onebox extents. Verify both
	// snapshot content and the event after that exact byte offset.
	large := mustTx(t, a)
	value := bytes.Repeat([]byte("x"), 180<<10)
	mustSet(t, large, []byte(a.Prefix+"large"), value)
	mustCommit(t, large)
	if err := tx.backend.journal.Checkpoint(ctx, tx.group.domain); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Mutate(ctx, "after-cut", Mutation{RequestID: "after-cut", Vector: []float64{11, 12}}, false); err != nil {
		t.Fatal(err)
	}
	// Create finished but the process died before NEXT or a root CAS.
	s := &fstoreJournalStorage{client: mustTx(t, b).(*fstoreTransaction).backend.client, block: 65536}
	domain, name := tx.group.domain, "journal/"+uuid.NewString()
	if err := s.Stage(ctx, domain, name); err != nil {
		t.Fatal(err)
	}
	w, err := s.Create(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Append(ctx, []byte("unlinked")); err != nil {
		t.Fatal(err)
	}
	if err = w.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	if rec, err := b.Get(ctx, "99"); err != nil || rec.Vector[0] != 99 {
		t.Fatal("takeover", rec, err)
	}
	if got, err := mustTx(t, b).Get(ctx, []byte(b.Prefix+"large")); err != nil || !bytes.Equal(got, value) {
		t.Fatal("multi-extent snapshot", err)
	}
	if batch, err := b.ReadEvents(ctx, 100, 0, 8); err != nil || len(batch.Events) != 1 || batch.Events[0].Record.ID != "after-cut" {
		t.Fatal("post-cut tail", batch, err)
	}
	for {
		_, found, err := s.allocations(domain).Get(ctx, []byte(name))
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err = s.client.Do(ctx, fstore.Request{Op: fstore.BlobGet, Key: []byte("vecdb-state/" + name)}); !missingFStore(err) {
		t.Fatal("orphan still reachable", err)
	}
}

func TestFStoreBlobJournal(t *testing.T) {
	namespace := "journal/" + uuid.NewString()
	a, objects := openTestFStore(t, namespace)
	ctx := context.Background()
	f := newGraphFixtureWithStorage(t, a, nil, objects)
	for i := 0; i < 5; i++ {
		if _, err := a.Mutate(ctx, fmt.Sprint(i), Mutation{RequestID: fmt.Sprintf("m%d", i), Vector: []float64{float64(i), 2}}, false); err != nil {
			t.Fatal(err)
		}
		if err := f.services[0].Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.services[1].Sync(ctx); err != nil {
		t.Fatal(err)
	}
	equalGraph(t, f.services[0].Index, f.services[1].Index)
	before, err := f.services[0].graphReplica.journal.Entry(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	tx := mustTx(t, a).(*fstoreTransaction)
	backend := tx.backend
	domain := "vecdb-txn-v1/" + a.Prefix
	assertOnlyRoot := func() {
		t.Helper()
		entries, err := backend.client.Group([]byte(domain)).ScanAll(ctx, fstore.ScanOptions{Limit: 128})
		if err != nil || len(entries) != 1 || !bytes.Equal(entries[0].Key, fstoreRootKey) {
			t.Fatalf("business records/log/receipts leaked into FMeta KV: %v, %v", entries, err)
		}
	}
	assertOnlyRoot()
	objectKey := "journal-proof/" + uuid.NewString()
	if err = objects.Client.Put(ctx, objects.Bucket, objectKey, []byte("snapshot body")); err != nil {
		t.Fatal(err)
	}
	objectGroup := objects.Client.(*fstoreBlobs).group
	objectRows, err := backend.client.Group([]byte(objectGroup.domain)).ScanAll(ctx, fstore.ScanOptions{Limit: 128})
	if err != nil || len(objectRows) != 1 || !bytes.Equal(objectRows[0].Key, fstoreRootKey) {
		t.Fatal("object index/intents escaped into FMeta KV", err)
	}
	rootBefore, _, err := backend.client.Group([]byte(domain)).Get(ctx, fstoreRootKey)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := openTestFStore(t, namespace)
	if _, err = b.Mutate(ctx, "remote", Mutation{RequestID: "remote", Vector: []float64{9, 2}}, false); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Get(ctx, "remote"); err != nil {
		t.Fatal(err)
	}
	rootAfter, _, err := backend.client.Group([]byte(domain)).Get(ctx, fstoreRootKey)
	if err != nil || !bytes.Equal(rootBefore, rootAfter) {
		t.Fatal("live second client stole writer", err)
	}
	if err = backend.journal.Checkpoint(ctx, domain); err != nil {
		t.Fatal(err)
	}
	assertOnlyRoot()
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := b.Get(ctx, "remote"); err != nil || got.Vector[0] != 9 {
		t.Fatal("takeover lost acknowledged value", got, err)
	}
	if _, err = b.Mutate(ctx, "after", Mutation{RequestID: "after", Vector: []float64{11, 2}}, false); err != nil {
		t.Fatal(err)
	}
	j := f.services[0].graphReplica.journal
	c := *j.c
	c.root = b
	j.c = &c
	after, err := j.Entry(ctx, 5)
	if err != nil || after.Position != before.Position || !bytes.Equal(after.PayloadData, before.PayloadData) {
		t.Fatal("Graph log/payload changed across checkpoint and takeover", err)
	}
}

func TestFStoreLegacyJournalRejected(t *testing.T) {
	r, _ := openTestFStore(t, "legacy-detection/"+uuid.NewString())
	tx := mustTx(t, r).(*fstoreTransaction)
	domain := "vecdb-txn-v1/" + r.Prefix + "tenants/t/legacy/"
	group := tx.backend.client.Group([]byte(domain))
	if _, err := group.Write(context.Background(), uuid.NewString(), []fstore.Mutation{{Key: fstoreStamp, Value: []byte("old")}, {Key: []byte("record/old"), Value: []byte("preserve")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.backend.journal.Execute(context.Background(), blobstate.Request{Domain: domain, Op: "read", End: "z", Limit: 1}); err == nil {
		t.Fatal("legacy data silently opened")
	}
	value, found, err := group.Get(context.Background(), []byte("record/old"))
	if err != nil || !found || string(value) != "preserve" {
		t.Fatal("legacy data modified", err)
	}
}
