package vector

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestCollectionDropResumesAndFencesStaleManager(t *testing.T) {
	ctx := context.Background()
	repo, db := newFakeRepo()
	mgr, e := NewCollectionManager(repo, partitionObjects(), nil)
	if e != nil {
		t.Fatal(e)
	}
	defer mgr.Close()
	if _, e = mgr.CreateTenant(ctx, Tenant{ID: "t"}); e != nil {
		t.Fatal(e)
	}
	col, e := mgr.CreateCollection(ctx, "t", CreateCollectionRequest{Name: "c", Dimension: 2})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = mgr.Mutate(ctx, "t", "c", "a", Mutation{RequestID: "a", Vector: []float64{1, 2}}, false); e != nil {
		t.Fatal(e)
	}
	if _, e = mgr.Catalog().DropCollection(ctx, "t", "c"); e != nil {
		t.Fatal(e)
	} // stop before physical cleanup
	if _, ok := db.data[repo.Prefix+"catalog/gc/"+col.CollectionID]; !ok {
		t.Fatal("missing durable GC job")
	}
	next, e := NewCollectionManager(repo, partitionObjects(), nil)
	if e != nil {
		t.Fatal(e)
	}
	defer next.Close()
	if e = next.Load(ctx); e != nil {
		t.Fatal(e)
	}
	if _, ok := db.data[repo.Prefix+"catalog/gc/"+col.CollectionID]; ok {
		t.Fatal("GC job not completed")
	}
	if _, ok := db.data[string(mgr.colWALHeadKey(col))]; ok {
		t.Fatal("WAL survived cleanup")
	}
	// A stale writer that retained a Collection cannot resurrect the old UUID.
	if e = mgr.persistMutationWAL(ctx, col, 2, Record{ID: "late", Revision: 1}, "late", "digest"); !errors.Is(e, ErrFenced) {
		t.Fatal("stale writer", e)
	}
	recreated, e := next.CreateCollection(ctx, "t", CreateCollectionRequest{Name: "c", Dimension: 2})
	if e != nil || recreated.CollectionID == col.CollectionID {
		t.Fatal(recreated, e)
	}
}

func TestCollectionWALGCUsesDurableCheckpointAndBoundedBatches(t *testing.T) {
	ctx := context.Background()
	repo, db := newFakeRepo()
	mgr, e := NewCollectionManager(repo, nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer mgr.Close()
	col := Collection{NamespacePrefix: "tenants/t/one/"}
	for i := uint64(1); i <= 5000; i++ {
		db.data[string(mgr.colWALKey(col, i))] = []byte(fmt.Sprint(i))
	}
	if e = mgr.trimCheckpointWAL(ctx, col); e != nil {
		t.Fatal(e)
	}
	if len(db.data) != 5000 {
		t.Fatal("pruned uncheckpointed WAL")
	}
	tx, _ := repo.begin()
	if e = putJSON(tx, mgr.colCheckpointKey(col), CollectionCheckpointMeta{CheckpointLSN: 4900}); e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(ctx); e != nil {
		t.Fatal(e)
	}
	before := db.commits
	if e = mgr.trimCheckpointWAL(ctx, col); e != nil {
		t.Fatal(e)
	}
	if db.commits-before != 20 {
		t.Fatal("GC was not bounded", db.commits-before)
	}
	for i := uint64(1); i <= 5000; i++ {
		_, exists := db.data[string(mgr.colWALKey(col, i))]
		if exists != (i > 4900) {
			t.Fatal("incorrect WAL retention", i)
		}
	}
}

func TestCollectionWALRejectsStaleHead(t *testing.T) {
	ctx := context.Background()
	repo, _ := newFakeRepo()
	mgr, e := NewCollectionManager(repo, nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer mgr.Close()
	col := Collection{CollectionID: "one", NamespacePrefix: "tenants/t/one/"}
	record := Record{ID: "a", Revision: 1}
	if e = mgr.persistMutationWAL(ctx, col, 1, record, "a", "first"); e != nil {
		t.Fatal(e)
	}
	if e = mgr.persistMutationWAL(ctx, col, 1, record, "b", "stale"); !errors.Is(e, ErrConflict) {
		t.Fatal("overwrote WAL", e)
	}
}
