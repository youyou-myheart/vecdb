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
	"time"
)

func TestStep5ADynamicRoutingScaleMetricAndKMeans(t *testing.T) {
	// 1. Dynamic routing breaks the 64-shard cap (test 128 shards + Cosine metric).
	const numShards = 128
	centroids := make([][]float64, numShards)
	for i := 0; i < numShards; i++ {
		ang := 2 * math.Pi * float64(i) / float64(numShards)
		centroids[i] = []float64{math.Cos(ang), math.Sin(ang)}
	}
	r, err := NewDynamicRouting(MetricCosine, centroids)
	if err != nil {
		t.Fatalf("128-shard dynamic routing rejected: %v", err)
	}
	if !r.IsDynamic() || len(r.Shards) != 128 || r.Version != 2 {
		t.Fatalf("unexpected dynamic routing: %+v", r)
	}
	// Scaling a query vector by 100x must still route to the exact same Cosine shard!
	q1 := []float64{math.Cos(0.5), math.Sin(0.5)}
	q2 := []float64{100 * math.Cos(0.5), 100 * math.Sin(0.5)}
	if r.target(q1) != r.target(q2) {
		t.Fatalf("Cosine routing not scale-invariant: %s vs %s", r.target(q1), r.target(q2))
	}
	ranked := r.QueryShards(q1)
	if len(ranked) != numShards || ranked[0] != r.target(q1) {
		t.Fatalf("QueryShards mismatch: len=%d first=%s target=%s", len(ranked), ranked[0], r.target(q1))
	}

	// 2. 2-means++ splits a bimodal cluster cleanly and rejects degenerate identical vectors.
	rng := rand.New(rand.NewSource(505))
	bimodal := make([][]float64, 0, 400)
	for i := 0; i < 200; i++ {
		bimodal = append(bimodal, []float64{-10 + rng.NormFloat64()*0.3, rng.NormFloat64() * 0.3})
		bimodal = append(bimodal, []float64{10 + rng.NormFloat64()*0.3, rng.NormFloat64() * 0.3})
	}
	cL, cR, bal, err := TrainSplitCentroids(bimodal, MetricL2, 42, 0.20)
	if err != nil || bal < 0.45 {
		t.Fatalf("bimodal 2-means++ failed: bal=%.2f err=%v", bal, err)
	}
	if cL[0] > -8 || cR[0] < 8 {
		t.Fatalf("unexpected split centroids: left=%v right=%v", cL, cR)
	}

	// All identical vectors must fail with ErrSplitUnbalanced.
	dup := make([][]float64, 100)
	for i := range dup {
		dup[i] = []float64{1, 2}
	}
	if _, _, _, err := TrainSplitCentroids(dup, MetricL2, 42, 0.20); !errors.Is(err, ErrSplitUnbalanced) {
		t.Fatalf("expected ErrSplitUnbalanced for degenerate duplicates, got %v", err)
	}
}

func TestStep5BOnlineSplitMergeRollbackAndContinuousMinVisible(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(5051))
	const dim = 8
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 16
	cfg.Quantization = QuantF32
	segPolicy := SegmentPolicy{MaxGrowingNodes: 150, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
	topoPolicy := SplitMergePolicy{
		MaxShardNodes:      200,
		MergeMaxNodes:      50,
		MinSplitBalance:    0.20,
		MaxConcurrentTasks: 2,
		DrainGracePeriod:   5 * time.Millisecond,
	}
	objects := partitionObjects()
	_ = objects.Ensure(ctx)

	dyn, err := NewDynamicShardedIndex(dim, cfg, segPolicy, topoPolicy, nil, nil, objects, "step5b/")
	if err != nil {
		t.Fatal(err)
	}
	defer dyn.Close()
	oracle := NewIndex(dim)

	// Insert 300 vectors in two clear clusters around [-10,0,...] and [+10,0,...] into initial single shard index-0000.
	batch := make([]Record, 300)
	for i := 0; i < 300; i++ {
		v := make([]float64, dim)
		center := -10.0
		if i%2 == 1 {
			center = 10.0
		}
		v[0] = center + rng.NormFloat64()*0.4
		for d := 1; d < dim; d++ {
			v[d] = rng.NormFloat64() * 0.4
		}
		batch[i] = Record{
			ID:       fmt.Sprintf("v-%04d", i),
			Revision: 1,
			Vector:   v,
			Payload:  map[string]string{"half": fmt.Sprint(i % 2)},
		}
	}
	if err := dyn.Apply(batch); err != nil {
		t.Fatal(err)
	}
	_ = oracle.Apply(batch)

	// 1. Test AbortTask rollback before cutover (PrepareSplit -> concurrent write via Dual-Dispatch -> AbortTask).
	prepTask, _, _, err := dyn.PrepareSplit(ctx, "index-0000")
	if err != nil {
		t.Fatal(err)
	}
	// Dual-Dispatch write during PREPARE must land in parent AND child, then survive AbortTask on parent!
	extra := Record{ID: "during-abort", Revision: 1, Vector: []float64{-10, 0, 0, 0, 0, 0, 0, 0}}
	if err := dyn.Apply([]Record{extra}); err != nil {
		t.Fatal(err)
	}
	_ = oracle.Apply([]Record{extra})
	if err := dyn.AbortTask(prepTask.ID, errors.New("injected backfill error")); err != nil {
		t.Fatal(err)
	}
	if r := dyn.Routing(); len(r.QueryShards(extra.Vector)) != 1 || r.QueryShards(extra.Vector)[0] != "index-0000" {
		t.Fatalf("rollback did not restore index-0000 as sole active shard: %+v", r.Shards)
	}
	if hits, _, err := dyn.Search(Search{Vector: extra.Vector, K: 1, MinVisible: &Token{ID: "during-abort", Revision: 1}}); err != nil || len(hits) != 1 || hits[0].ID != "during-abort" {
		t.Fatalf("record written during aborted split lost: hits=%v err=%v", hits, err)
	}

	// 2. Live zero-downtime Online Split with concurrent readers & writers!
	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	var writeSeq atomic.Uint64
	writeSeq.Store(1)

	// 6 concurrent readers hitting MinVisible and exact queries continuously across the Split cutover!
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			qVec := batch[id*10].Vector
			for !stop.Load() {
				hits, _, err := dyn.Search(Search{
					Vector:     qVec,
					K:          10,
					MinVisible: &Token{ID: "during-abort", Revision: 1},
				})
				if err != nil {
					errCh <- err
					return
				}
				seen := map[string]bool{}
				for _, h := range hits {
					if seen[h.ID] {
						errCh <- fmt.Errorf("duplicate ID %s during online split", h.ID)
						return
					}
					seen[h.ID] = true
				}
			}
		}(r)
	}

	// Concurrent writer updating existing records & adding new records across Split!
	var writerMu sync.Mutex
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			rev := writeSeq.Add(1)
			v := make([]float64, dim)
			v[0] = 10.0
			rec := Record{ID: fmt.Sprintf("live-split-%02d", i), Revision: rev, Vector: v, Payload: map[string]string{"half": "1"}}
			if err := dyn.Apply([]Record{rec}); err != nil {
				errCh <- err
				return
			}
			writerMu.Lock()
			_ = oracle.Apply([]Record{rec})
			writerMu.Unlock()
			time.Sleep(time.Millisecond)
		}
	}()

	splitTask, err := dyn.AutoRebalanceTopology(ctx)
	stop.Store(true)
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent split error: %v", e)
	}
	if err != nil || splitTask == nil || splitTask.Kind != "split" || splitTask.Phase != PhaseDone {
		t.Fatalf("auto split failed: task=%+v err=%v", splitTask, err)
	}

	// Verify 2 active child shards exist and 100% exact parity with oracle!
	activeShards := dyn.Routing().QueryShards(batch[0].Vector)
	if len(activeShards) != 2 {
		t.Fatalf("expected 2 active shards after split, got %v", activeShards)
	}
	for _, qVec := range [][]float64{batch[0].Vector, batch[1].Vector} {
		want, _ := oracle.Search(Search{Vector: qVec, K: 15, Exact: true})
		got, _, err := dyn.Search(Search{Vector: qVec, K: 15, Exact: true})
		if err != nil || len(got) != len(want) {
			t.Fatalf("post-split exact parity failed: got=%d want=%d err=%v", len(got), len(want), err)
		}
		for i := range want {
			if got[i].ID != want[i].ID {
				t.Fatalf("post-split hit %d mismatch: got=%s want=%s", i, got[i].ID, want[i].ID)
			}
		}
	}

	// 3. Online Merge (2 -> 1): delete most records so combined live <= MergeMaxNodes(50), then AutoRebalance merges!
	var dels []Record
	for i := 0; i < 270; i++ {
		dels = append(dels, Record{ID: fmt.Sprintf("v-%04d", i), Revision: 100, Deleted: true})
	}
	for i := 0; i < 40; i++ {
		dels = append(dels, Record{ID: fmt.Sprintf("live-split-%02d", i), Revision: 100, Deleted: true})
	}
	if err := dyn.Apply(dels); err != nil {
		t.Fatal(err)
	}
	_ = oracle.Apply(dels)

	mergeTask, err := dyn.AutoRebalanceTopology(ctx)
	if err != nil || mergeTask == nil || mergeTask.Kind != "merge" || mergeTask.Phase != PhaseDone {
		t.Fatalf("auto merge failed: task=%+v err=%v", mergeTask, err)
	}
	if postMerge := dyn.Routing().QueryShards(batch[299].Vector); len(postMerge) != 1 {
		t.Fatalf("expected 1 active shard after merge, got %v", postMerge)
	}
	wantM, _ := oracle.Search(Search{Vector: batch[299].Vector, K: 20, Exact: true})
	gotM, _, err := dyn.Search(Search{Vector: batch[299].Vector, K: 20, Exact: true})
	if err != nil || len(gotM) != len(wantM) {
		t.Fatalf("post-merge exact parity failed: got=%d want=%d err=%v", len(gotM), len(wantM), err)
	}
	for i := range wantM {
		if gotM[i].ID != wantM[i].ID {
			t.Fatalf("post-merge hit %d mismatch: got=%s want=%s", i, gotM[i].ID, wantM[i].ID)
		}
	}
}

func TestStep5CMultiTenantIsolationDropRecreateAndRateLimits(t *testing.T) {
	ctx := context.Background()
	repo, _ := newFakeRepo()
	objects := partitionObjects()
	_ = objects.Ensure(ctx)

	mgr, err := NewCollectionManager(repo, objects, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Create tenant with tight QPS (MaxWriteQPS=3) and MaxCollections=2.
	q := DefaultTenantQuota()
	q.MaxCollections = 2
	q.MaxWriteQPS = 3
	if _, err := mgr.CreateTenant(ctx, Tenant{
		ID:    "t1",
		Quota: q,
		APIKeys: []APIKeyRecord{
			{KeyID: "k1", TokenHash: HashAPIToken("tok-t1-admin"), Role: RoleAdmin},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTenant(ctx, Tenant{
		ID: "t2",
		APIKeys: []APIKeyRecord{
			{KeyID: "k2", TokenHash: HashAPIToken("tok-t2-admin"), Role: RoleAdmin},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Authenticate check + Catalog persistence Load check.
	if tid, role, ok := mgr.Authenticate("tok-t1-admin"); !ok || tid != "t1" || role != RoleAdmin {
		t.Fatalf("authenticate failed: %q %q %v", tid, role, ok)
	}
	if err := mgr.Catalog().Load(ctx); err != nil {
		t.Fatal(err)
	}

	// Create two collections with DIFFERENT dimensions & metrics inside the SAME process!
	c1, err := mgr.CreateCollection(ctx, "t1", CreateCollectionRequest{
		Name: "col-a", Dimension: 4,
		Config: &IndexConfig{M: 8, EFConstruction: 32, EFSearch: 32, ExactThreshold: 8, MaxCandidates: 256, Metric: MetricL2, Quantization: QuantF32},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateCollection(ctx, "t1", CreateCollectionRequest{
		Name: "col-b", Dimension: 8,
		Config: &IndexConfig{M: 8, EFConstruction: 32, EFSearch: 32, ExactThreshold: 8, MaxCandidates: 256, Metric: MetricCosine, Quantization: QuantSQ8},
	}); err != nil {
		t.Fatal(err)
	}
	// Third collection for t1 must hit MaxCollections=2 quota!
	if _, err := mgr.CreateCollection(ctx, "t1", CreateCollectionRequest{Name: "col-c", Dimension: 4}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on 3rd collection, got %v", err)
	}

	// Tenant t2 creates its own collection with the same name "col-a" and different dimension (6) — full isolation!
	if _, err := mgr.CreateCollection(ctx, "t2", CreateCollectionRequest{Name: "col-a", Dimension: 6}); err != nil {
		t.Fatal(err)
	}

	// Write 3 vectors to t1/col-a (consumes burst=3); 4th immediate write must hit ErrRateLimited!
	for i := 0; i < 3; i++ {
		if _, err := mgr.Mutate(ctx, "t1", "col-a", fmt.Sprintf("id-%d", i), Mutation{RequestID: fmt.Sprintf("w-%d", i), Vector: []float64{float64(i), 0, 0, 0}}, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := mgr.Mutate(ctx, "t1", "col-a", "id-burst", Mutation{RequestID: "w-burst", Vector: []float64{9, 0, 0, 0}}, false); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited after burst exceeded, got %v", err)
	}

	// Drop and recreate t1/col-a: gets brand-new CollectionID UUID and zero stale records!
	if _, err := mgr.DropCollection(ctx, "t1", "col-a"); err != nil {
		t.Fatal(err)
	}
	c1New, err := mgr.CreateCollection(ctx, "t1", CreateCollectionRequest{Name: "col-a", Dimension: 4})
	if err != nil {
		t.Fatal(err)
	}
	if c1New.CollectionID == c1.CollectionID || c1New.NamespacePrefix == c1.NamespacePrefix {
		t.Fatalf("recreated collection reused old UUID/prefix: %s", c1New.CollectionID)
	}
	if _, err := mgr.Get("t1", "col-a", "id-0"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("dropped collection data leaked into recreated collection: %v", err)
	}
}

func BenchmarkStep5DynamicSplitSearch(b *testing.B) {
	ctx := context.Background()
	records := dataset(10000, 128)
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 64
	cfg.Quantization = QuantF32
	segPolicy := SegmentPolicy{MaxGrowingNodes: 5000, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
	topoPolicy := SplitMergePolicy{MaxShardNodes: 6000, MergeMaxNodes: 1000, MinSplitBalance: 0.15, MaxConcurrentTasks: 2, DrainGracePeriod: 0}

	dyn, err := NewDynamicShardedIndex(128, cfg, segPolicy, topoPolicy, nil, nil, nil, "bench5/")
	if err != nil {
		b.Fatal(err)
	}
	defer dyn.Close()
	if err := dyn.Apply(records); err != nil {
		b.Fatal(err)
	}
	// Trigger an online split so 10,000 vectors span 2 mmap-backed shards.
	if _, err := dyn.SplitShard(ctx, "index-0000"); err != nil {
		b.Fatal(err)
	}
	qUnf := Search{Vector: records[100].Vector, K: 10}
	qFilt := Search{Vector: records[3].Vector, K: 10, Filter: map[string]string{"group": "3"}}

	b.Run("dynamic-2shards-unfiltered-f32", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _, _ = dyn.Search(qUnf)
		}
	})
	b.Run("dynamic-2shards-filtered-10pct-f32", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _, _ = dyn.Search(qFilt)
		}
	})
}
