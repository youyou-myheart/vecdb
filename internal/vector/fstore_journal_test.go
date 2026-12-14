//go:build fstore

package vector

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"example.com/vector-storage/internal/blobstate"
	"github.com/google/uuid"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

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
