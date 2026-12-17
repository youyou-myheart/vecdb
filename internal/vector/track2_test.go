package vector

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestHNSWGrowingFlatAndAsyncSeal(t *testing.T) {
	cfg := DefaultIndexConfig()
	cfg.Quantization = QuantF32
	cfg.ExactThreshold = 4
	idx, err := NewHNSWIndex(4, cfg)
	if err != nil {
		t.Fatal(err)
	}
	idx.EnableGrowingFlat(16)
	defer idx.StopGrowingSeal()

	// Insert 64 vectors quickly into Growing Flat buffer.
	batch := make([]Record, 64)
	for i := 0; i < 64; i++ {
		batch[i] = Record{
			ID:       fmt.Sprintf("g-%03d", i),
			Revision: 1,
			Vector:   []float64{float64(i), 1, 2, 3},
			Payload:  map[string]string{"bucket": fmt.Sprintf("b%d", i%4)},
		}
	}
	if err := idx.Apply(batch); err != nil {
		t.Fatal(err)
	}

	// Immediately searchable via ANN Search (even before async seal finishes).
	hits, err := idx.Search(Search{Vector: []float64{42, 1, 2, 3}, K: 1, EFSearch: 32})
	if err != nil || len(hits) != 1 || hits[0].ID != "g-042" || hits[0].Distance > 1e-4 {
		t.Fatalf("immediate growing search mismatch: hits=%+v err=%v", hits, err)
	}
	// Filtered search across growing/sealed records.
	fhits, err := idx.Search(Search{Vector: []float64{42, 1, 2, 3}, K: 5, Filter: map[string]string{"bucket": "b2"}, EFSearch: 32})
	if err != nil || len(fhits) == 0 || fhits[0].ID != "g-042" {
		t.Fatalf("filtered growing search mismatch: hits=%+v err=%v", fhits, err)
	}

	// Wait for background async seal to drain growing buffer to 0.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := idx.Stats()
		if st.GrowingRecords == 0 && st.GraphNodes >= 64 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if st := idx.Stats(); st.GrowingRecords != 0 || st.Live != 64 {
		t.Fatalf("async seal did not drain growing buffer: %+v", st)
	}

	// Overwrite a sealed vector and delete another; verify superseded sealed nodes never return.
	if err := idx.Apply([]Record{
		{ID: "g-042", Revision: 2, Vector: []float64{999, 1, 2, 3}, Payload: map[string]string{"bucket": "b2"}},
		{ID: "g-010", Revision: 2, Deleted: true},
	}); err != nil {
		t.Fatal(err)
	}
	hits, err = idx.Search(Search{Vector: []float64{999, 1, 2, 3}, K: 1, EFSearch: 32})
	if err != nil || len(hits) != 1 || hits[0].ID != "g-042" || hits[0].Revision != 2 {
		t.Fatalf("updated vector search mismatch: hits=%+v err=%v", hits, err)
	}
	hits, err = idx.Search(Search{Vector: []float64{10, 1, 2, 3}, K: 3, EFSearch: 32})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hits {
		if h.ID == "g-010" {
			t.Fatalf("deleted vector returned in search: %+v", h)
		}
	}

	// ExportState flushes growing records and restores cleanly.
	snap, err := idx.ExportState()
	if err != nil {
		t.Fatal(err)
	}
	restored, err := RestoreHNSW(snap)
	if err != nil {
		t.Fatal(err)
	}
	rhits, err := restored.Search(Search{Vector: []float64{999, 1, 2, 3}, K: 1, EFSearch: 32})
	if err != nil || len(rhits) != 1 || rhits[0].ID != "g-042" || rhits[0].Revision != 2 {
		t.Fatalf("restored search mismatch: hits=%+v err=%v", rhits, err)
	}
}

func TestCollectionManagerGroupCommitAndMutateBatch(t *testing.T) {
	mgr, err := NewCollectionManager(nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	ctx := context.Background()
	if _, err := mgr.CreateTenant(ctx, Tenant{ID: "t1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateCollection(ctx, "t1", CreateCollectionRequest{Name: "c1", Dimension: 4}); err != nil {
		t.Fatal(err)
	}

	// Concurrent Mutate calls coalesce cleanly through collectionWriteGroup.
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for j := 0; j < 4; j++ {
				id := fmt.Sprintf("mt-%02d-%02d", w, j)
				rec, err := mgr.Mutate(ctx, "t1", "c1", id, Mutation{
					RequestID: "req-" + id,
					Vector:    []float64{float64(w), float64(j), 1, 2},
				}, false)
				if err != nil || rec.Revision != 1 {
					errs <- fmt.Errorf("mutate %s: rev=%d err=%v", id, rec.Revision, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// MutateBatch with idempotent replay and CAS conflict in the same batch.
	badRev := uint64(99)
	items := []BatchMutationItem{
		{ID: "b1", Mutation: Mutation{RequestID: "br1", Vector: []float64{10, 20, 30, 40}}},
		{ID: "b1", Mutation: Mutation{RequestID: "br1", Vector: []float64{10, 20, 30, 40}}}, // idempotent replay
		{ID: "b2", Mutation: Mutation{RequestID: "br2", Vector: []float64{1, 2, 3, 4}, ExpectedRevision: &badRev}},
		{ID: "b3", Mutation: Mutation{RequestID: "br3", Vector: []float64{5, 6, 7, 8}}},
	}
	res := mgr.MutateBatch(ctx, "t1", "c1", items)
	if res[0].Err != nil || res[0].Record.Revision != 1 {
		t.Fatalf("item 0 failed: %+v", res[0])
	}
	if res[1].Err != nil || res[1].Record.Revision != 1 {
		t.Fatalf("item 1 idempotent replay failed: %+v", res[1])
	}
	if !errors.Is(res[2].Err, ErrConflict) {
		t.Fatalf("item 2 expected ErrConflict, got %+v", res[2])
	}
	if res[3].Err != nil || res[3].Record.Revision != 1 {
		t.Fatalf("item 3 failed: %+v", res[3])
	}

	got, err := mgr.Get("t1", "c1", "b1")
	if err != nil || got.Revision != 1 || got.Vector[0] != 10 {
		t.Fatalf("Get b1 mismatch: %+v err=%v", got, err)
	}
}
