package vector

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
)

func TestP0MultiTenantCheckpointAndColdStartRecovery(t *testing.T) {
	repo, _ := newFakeRepo()
	verifyMultiTenantRecovery(t, repo, partitionObjects())
}

func verifyMultiTenantRecovery(t *testing.T, repo *Repository, objects *Objects) {
	t.Helper()
	ctx := context.Background()
	if err := objects.Ensure(ctx); err != nil {
		t.Fatal(err)
	}

	mgr1, err := NewCollectionManager(repo, objects, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Create two isolated tenants with custom quotas.
	qA := DefaultTenantQuota()
	qA.MaxVectors = 500
	if _, err := mgr1.CreateTenant(ctx, Tenant{
		ID:    "alpha",
		Quota: qA,
		APIKeys: []APIKeyRecord{
			{KeyID: "k-admin", TokenHash: HashAPIToken("alpha-admin-secret"), Role: RoleAdmin},
			{KeyID: "k-read", TokenHash: HashAPIToken("alpha-read-secret"), Role: RoleReader},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr1.CreateTenant(ctx, Tenant{
		ID: "beta",
		APIKeys: []APIKeyRecord{
			{KeyID: "k-admin", TokenHash: HashAPIToken("beta-admin-secret"), Role: RoleAdmin},
		},
	}); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultIndexConfig()
	cfg.M = 8
	cfg.EFConstruction = 40
	cfg.EFSearch = 40
	cfg.ExactThreshold = 8
	cfg.Metric = MetricL2
	cfg.Quantization = QuantF32

	if _, err := mgr1.CreateCollection(ctx, "alpha", CreateCollectionRequest{
		Name:      "docs",
		Dimension: 8,
		Config:    &cfg,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr1.CreateCollection(ctx, "beta", CreateCollectionRequest{
		Name:      "docs",
		Dimension: 4,
	}); err != nil {
		t.Fatal(err)
	}

	// Insert bimodal vectors into alpha/docs so online SplitShard creates 2 shards + .vseg files.
	rng := rand.New(rand.NewSource(101))
	for i := 0; i < 80; i++ {
		v := make([]float64, 8)
		center := -3.0
		if i%2 == 1 {
			center = 3.0
		}
		v[0] = center + (rng.Float64()-0.5)*0.2
		for d := 1; d < 8; d++ {
			v[d] = rng.Float64() * 0.2
		}
		if _, err := mgr1.Mutate(ctx, "alpha", "docs", fmt.Sprintf("doc-%03d", i), Mutation{
			RequestID: fmt.Sprintf("init-%03d", i),
			Vector:    v,
			Payload:   map[string]string{"cluster": fmt.Sprintf("c%d", i%2), "rare": fmt.Sprintf("%d", i%10)},
		}, false); err != nil {
			t.Fatalf("insert doc-%03d: %v", i, err)
		}
	}
	// Insert a record into beta/docs.
	if _, err := mgr1.Mutate(ctx, "beta", "docs", "b-1", Mutation{
		RequestID: "beta-init-1",
		Vector:    []float64{1, 2, 3, 4},
		Payload:   map[string]string{"env": "prod"},
	}, false); err != nil {
		t.Fatal(err)
	}

	// Trigger online Split (1 -> 2 shards, .vseg uploaded to objects).
	splitTask, err := mgr1.SplitShard(ctx, "alpha", "docs", "index-0000")
	if err != nil {
		t.Fatalf("split shard: %v", err)
	}
	if splitTask.Phase != PhaseDone || len(splitTask.Targets) != 2 {
		t.Fatalf("unexpected split task: %+v", splitTask)
	}

	// Checkpoint alpha/docs (persists DynamicIndexCheckpoint + trims WAL <= 80).
	cpMeta, err := mgr1.Checkpoint(ctx, "alpha", "docs")
	if err != nil {
		t.Fatalf("checkpoint alpha/docs: %v", err)
	}
	if cpMeta.CheckpointLSN != 80 || cpMeta.Manifest.Key == "" {
		t.Fatalf("unexpected checkpoint meta: %+v", cpMeta)
	}

	// Append post-checkpoint WAL tail: 5 new docs, 1 update, and 1 delete of a checkpointed doc!
	for i := 80; i < 85; i++ {
		v := []float64{3.1, 0.1, 0, 0, 0, 0, 0, float64(i - 80)}
		if _, err := mgr1.Mutate(ctx, "alpha", "docs", fmt.Sprintf("doc-%03d", i), Mutation{
			RequestID: fmt.Sprintf("tail-add-%d", i),
			Vector:    v,
			Payload:   map[string]string{"cluster": "c1", "tail": "yes"},
		}, false); err != nil {
			t.Fatalf("tail add: %v", err)
		}
	}
	rev1 := uint64(1)
	if _, err := mgr1.Mutate(ctx, "alpha", "docs", "doc-000", Mutation{
		RequestID:        "tail-upd-0",
		Vector:           []float64{3.5, 0, 0, 0, 0, 0, 0, 0},
		Payload:          map[string]string{"cluster": "c1", "updated": "true"},
		ExpectedRevision: &rev1,
	}, false); err != nil {
		t.Fatalf("tail update: %v", err)
	}
	if _, err := mgr1.Mutate(ctx, "alpha", "docs", "doc-001", Mutation{
		RequestID: "tail-del-1",
	}, true); err != nil {
		t.Fatalf("tail delete: %v", err)
	}

	// Capture expected search hits before restart.
	qVec := []float64{3.1, 0.1, 0, 0, 0, 0, 0, 0}
	preHits, _, err := mgr1.Search(ctx, "alpha", "docs", Search{Vector: qVec, K: 5, Exact: true})
	if err != nil {
		t.Fatal(err)
	}
	preStats, err := mgr1.Stats("alpha", "docs")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate full process restart: Close mgr1 and build mgr2 with a fresh SegmentCache.
	if err := mgr1.Close(); err != nil {
		t.Fatal(err)
	}
	mgr2, err := NewCollectionManager(repo, objects, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()
	if err := mgr2.Load(ctx); err != nil {
		t.Fatalf("mgr2.Load failed: %v", err)
	}

	// 1. Verify authentication & roles survived restart.
	if tid, role, ok := mgr2.Authenticate("alpha-read-secret"); !ok || tid != "alpha" || role != RoleReader {
		t.Fatalf("auth mismatch after restart: %q %q %v", tid, role, ok)
	}
	// 2. Verify 2-shard post-split topology survived restart.
	postStats, err := mgr2.Stats("alpha", "docs")
	if err != nil {
		t.Fatal(err)
	}
	if postStats.Routing.Version != preStats.Routing.Version || postStats.Live != preStats.Live {
		t.Fatalf("stats mismatch after restart: got live=%d ver=%d want live=%d ver=%d",
			postStats.Live, postStats.Routing.Version, preStats.Live, preStats.Routing.Version)
	}
	// 3. Verify checkpointed + WAL-tail update + WAL-tail delete + WAL-tail add records.
	if rec, err := mgr2.Get("alpha", "docs", "doc-000"); err != nil || rec.Revision != 2 || rec.Payload["updated"] != "true" {
		t.Fatalf("updated record mismatch after restart: %+v err=%v", rec, err)
	}
	if _, err := mgr2.Get("alpha", "docs", "doc-001"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted doc-001 to stay ErrNotFound after restart, got %v", err)
	}
	if rec, err := mgr2.Get("alpha", "docs", "doc-084"); err != nil || rec.Payload["tail"] != "yes" {
		t.Fatalf("WAL tail record missing after restart: %+v err=%v", rec, err)
	}
	if rec, err := mgr2.Get("beta", "docs", "b-1"); err != nil || rec.Payload["env"] != "prod" {
		t.Fatalf("beta WAL-only record missing after restart: %+v err=%v", rec, err)
	}
	// 4. Verify exact search results match pre-restart.
	postHits, _, err := mgr2.Search(ctx, "alpha", "docs", Search{Vector: qVec, K: 5, Exact: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(postHits) != len(preHits) {
		t.Fatalf("hit count mismatch: got=%d want=%d", len(postHits), len(preHits))
	}
	for i := range preHits {
		if postHits[i].ID != preHits[i].ID || postHits[i].Revision != preHits[i].Revision || math.Abs(postHits[i].Distance-preHits[i].Distance) > 1e-4 {
			t.Fatalf("hit[%d] mismatch after restart: got=%+v want=%+v", i, postHits[i], preHits[i])
		}
	}
	// 5. Verify idempotency receipt survived restart (same request_id + same digest succeeds; different digest -> ErrConflict).
	if rec, err := mgr2.Mutate(ctx, "alpha", "docs", "doc-084", Mutation{
		RequestID: "tail-add-84",
		Vector:    []float64{3.1, 0.1, 0, 0, 0, 0, 0, 4},
		Payload:   map[string]string{"cluster": "c1", "tail": "yes"},
	}, false); err != nil || rec.Revision != 1 {
		t.Fatalf("idempotent replay after restart failed: %+v err=%v", rec, err)
	}
	if _, err := mgr2.Mutate(ctx, "alpha", "docs", "doc-084", Mutation{
		RequestID: "tail-add-84",
		Vector:    []float64{9, 9, 9, 9, 9, 9, 9, 9},
	}, false); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on mismatched idempotent replay, got %v", err)
	}
	// 6. Verify List pagination works after restart.
	page, err := mgr2.List("alpha", "docs", ListOptions{Limit: 10})
	if err != nil || len(page.Records) != 10 || page.NextCursor == "" {
		t.Fatalf("list pagination failed after restart: len=%d cursor=%q err=%v", len(page.Records), page.NextCursor, err)
	}
}

func TestP1BitsetInvertedFilterAndVectorF32Parity(t *testing.T) {
	ctx := context.Background()
	metrics := []string{MetricL2, MetricIP, MetricCosine}
	quants := []string{QuantF32, QuantSQ8, QuantF64}

	for _, metric := range metrics {
		for _, quant := range quants {
			cfg := DefaultIndexConfig()
			cfg.M = 8
			cfg.EFConstruction = 48
			cfg.EFSearch = 48
			cfg.ExactThreshold = 64
			cfg.Metric = metric
			cfg.Quantization = quant

			segPol := DefaultSegmentPolicy()
			si, err := NewSegmentedIndex(16, cfg, segPol, nil)
			if err != nil {
				t.Fatalf("%s/%s new: %v", metric, quant, err)
			}
			oracle, err := NewExactIndexWithMetric(16, metric)
			if err != nil {
				t.Fatal(err)
			}

			rng := rand.New(rand.NewSource(777))
			batch := make([]Record, 240)
			for i := 0; i < 240; i++ {
				v := make([]float64, 16)
				for d := range v {
					v[d] = rng.Float64()*2 - 1
				}
				// "dense" has 120 items per bucket (> 64 dense bitset threshold);
				// "sparse" has 12 items per bucket (<= 64 compact sorted labels).
				batch[i] = Record{
					ID:       fmt.Sprintf("r-%03d", i),
					Revision: 1,
					Vector:   v,
					Payload: map[string]string{
						"dense":  fmt.Sprintf("d%d", i%2),
						"dense2": fmt.Sprintf("b%d", i%3),
						"sparse": fmt.Sprintf("s%d", i%20),
					},
				}
			}
			if err := si.Apply(batch); err != nil {
				t.Fatal(err)
			}
			if err := oracle.Apply(batch); err != nil {
				t.Fatal(err)
			}
			if _, _, err := si.SealNow(ctx); err != nil {
				t.Fatalf("seal %s/%s: %v", metric, quant, err)
			}

			// Mask some records via updates/deletes after seal to verify live bitset & posting removal.
			var churn []Record
			for i := 0; i < 30; i += 3 {
				churn = append(churn, Record{ID: fmt.Sprintf("r-%03d", i), Revision: 2, Deleted: true})
			}
			if err := si.Apply(churn); err != nil {
				t.Fatal(err)
			}
			if err := oracle.Apply(churn); err != nil {
				t.Fatal(err)
			}

			q64 := make([]float64, 16)
			q32 := make([]float32, 16)
			for d := range q64 {
				v := rng.Float64()*2 - 1
				q64[d] = v
				q32[d] = float32(v)
			}

			filters := []map[string]string{
				nil,                                  // unfiltered
				{"sparse": "s3"},                     // single sparse posting (<=64)
				{"dense": "d1"},                      // single dense bitset (>64)
				{"dense": "d0", "dense2": "b1"},      // dense AND dense bitset intersection
				{"dense": "d1", "sparse": "s5"},      // dense AND sparse stack intersection
				{"sparse": "s2", "dense2": "b2"},     // sparse AND dense
				{"sparse": "nonexistent"},            // empty match
			}

			for _, f := range filters {
				want, err := oracle.Search(Search{Vector: q64, K: 5, Filter: f, Exact: true})
				if err != nil {
					t.Fatal(err)
				}
				got64, _, err := si.SearchWithStats(Search{Vector: q64, K: 5, Filter: f, Exact: true})
				if err != nil {
					t.Fatalf("%s/%s f=%v f64 err: %v", metric, quant, f, err)
				}
				got32, _, err := si.SearchWithStats(Search{VectorF32: q32, K: 5, Filter: f, Exact: true})
				if err != nil {
					t.Fatalf("%s/%s f=%v f32 err: %v", metric, quant, f, err)
				}
				if len(got64) != len(want) || len(got32) != len(want) {
					t.Fatalf("%s/%s f=%v len mismatch: got64=%d got32=%d want=%d", metric, quant, f, len(got64), len(got32), len(want))
				}
				if quant != QuantSQ8 {
					for j := range want {
						if got64[j].ID != want[j].ID || got32[j].ID != want[j].ID {
							t.Fatalf("%s/%s f=%v rank %d ID mismatch: got64=%s got32=%s want=%s", metric, quant, f, j, got64[j].ID, got32[j].ID, want[j].ID)
						}
					}
				}
			}
			_ = si.Close()
		}
	}
}

func TestP1LockFreeSearchConcurrentWriteAndSplitRace(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultIndexConfig()
	cfg.M = 8
	cfg.EFConstruction = 32
	cfg.EFSearch = 32
	cfg.ExactThreshold = 16
	cfg.Quantization = QuantF32
	segPol := SegmentPolicy{MaxGrowingNodes: 500, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
	topoPol := SplitMergePolicy{MaxShardNodes: 500, MergeMaxNodes: 500, MinSplitBalance: 0.15, MaxConcurrentTasks: 2, DrainGracePeriod: 0}

	dyn, err := NewDynamicShardedIndex(16, cfg, segPol, topoPol, nil, nil, nil, "p1-race/")
	if err != nil {
		t.Fatal(err)
	}
	defer dyn.Close()

	rng := rand.New(rand.NewSource(999))
	seed := make([]Record, 200)
	for i := 0; i < 200; i++ {
		v := make([]float64, 16)
		if i%2 == 0 {
			v[0] = -3.0 + rng.Float64()*0.2
		} else {
			v[0] = 3.0 + rng.Float64()*0.2
		}
		for d := 1; d < 16; d++ {
			v[d] = rng.Float64() * 0.2
		}
		seed[i] = Record{
			ID:       fmt.Sprintf("seed-%03d", i),
			Revision: 1,
			Vector:   v,
			Payload:  map[string]string{"tag": fmt.Sprintf("t%d", i%5)},
		}
	}
	if err := dyn.Apply(seed); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// 8 concurrent lock-free readers alternating Vector and VectorF32 + filtered search.
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			q64 := make([]float64, 16)
			q32 := make([]float32, 16)
			q64[0] = 3.0
			q32[0] = 3.0
			for iter := 0; !stop.Load(); iter++ {
				var q Search
				if iter%2 == 0 {
					q = Search{VectorF32: q32, K: 5}
				} else {
					q = Search{Vector: q64, K: 5, Filter: map[string]string{"tag": fmt.Sprintf("t%d", iter%5)}}
				}
				if _, _, err := dyn.Search(q); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		}(r)
	}

	// 2 concurrent writers mutating records with monotonic revisions and verifying MinVisible.
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for rev := uint64(1); !stop.Load() && rev <= 60; rev++ {
				id := fmt.Sprintf("live-%d-%d", wid, rev%15)
				v := make([]float64, 16)
				v[0] = 3.0
				if wid == 0 {
					v[0] = -3.0
				}
				v[1] = float64(rev) * 0.01
				if err := dyn.Apply([]Record{{ID: id, Revision: rev, Vector: v, Payload: map[string]string{"tag": "t0"}}}); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				if _, _, err := dyn.Search(Search{Vector: v, K: 5, MinVisible: &Token{ID: id, Revision: rev}}); err != nil {
					select {
					case errCh <- fmt.Errorf("MinVisible failed for %s rev %d: %w", id, rev, err):
					default:
					}
					return
				}
			}
		}(w)
	}

	// Concurrently execute Split (1 -> 2) and Merge (2 -> 1) while readers & writers run!
	tSplit, err := dyn.SplitShard(ctx, "index-0000")
	if err != nil {
		stop.Store(true)
		wg.Wait()
		t.Fatalf("concurrent SplitShard failed: %v", err)
	}
	mergedC := make([]float64, 16)
	if _, err := dyn.MergeShards(ctx, tSplit.Targets[0], tSplit.Targets[1], mergedC); err != nil {
		stop.Store(true)
		wg.Wait()
		t.Fatalf("concurrent MergeShards failed: %v", err)
	}

	stop.Store(true)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
}
