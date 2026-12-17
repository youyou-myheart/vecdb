package vector

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestStep5CascadingSplitMergeAndCrossShardMove stresses multi-generation
// topology evolution: 1 -> 2 -> 4 cascading splits, cross-shard vector moves
// (targeted tombstones), deletions + resurrections, and 4 -> 3 -> 2 cascading
// merges, asserting 100% exact parity against ExactIndex at every single stage.
func TestStep5CascadingSplitMergeAndCrossShardMove(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(5501))
	const dim = 8
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 16
	cfg.Quantization = QuantF32
	segPolicy := SegmentPolicy{MaxGrowingNodes: 120, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
	topoPolicy := SplitMergePolicy{MaxShardNodes: 1000, MergeMaxNodes: 1000, MinSplitBalance: 0.15, MaxConcurrentTasks: 2, DrainGracePeriod: 0}

	dyn, err := NewDynamicShardedIndex(dim, cfg, segPolicy, topoPolicy, nil, nil, nil, "cascade/")
	if err != nil {
		t.Fatal(err)
	}
	defer dyn.Close()
	oracle := NewIndex(dim)

	// 4 well-separated quadrant clusters (80 vectors each = 320 total).
	quads := [4][2]float64{{-20, -20}, {-20, 20}, {20, -20}, {20, 20}}
	recs := make([]Record, 0, 320)
	for q := 0; q < 4; q++ {
		for i := 0; i < 80; i++ {
			v := make([]float64, dim)
			v[0] = quads[q][0] + rng.NormFloat64()*0.5
			v[1] = quads[q][1] + rng.NormFloat64()*0.5
			for d := 2; d < dim; d++ {
				v[d] = rng.NormFloat64() * 0.5
			}
			recs = append(recs, Record{
				ID:       fmt.Sprintf("q%d-%03d", q, i),
				Revision: 1,
				Vector:   v,
				Payload:  map[string]string{"quad": fmt.Sprint(q)},
			})
		}
	}
	if err := dyn.Apply(recs); err != nil {
		t.Fatal(err)
	}
	_ = oracle.Apply(recs)

	assertParity := func(stage string) {
		t.Helper()
		for q := 0; q < 4; q++ {
			qv := make([]float64, dim)
			qv[0], qv[1] = quads[q][0], quads[q][1]
			for _, filter := range []map[string]string{nil, {"quad": fmt.Sprint(q)}} {
				query := Search{Vector: qv, K: 15, Exact: true, Filter: filter}
				want, err := oracle.Search(query)
				if err != nil {
					t.Fatalf("%s oracle: %v", stage, err)
				}
				got, _, err := dyn.Search(query)
				if err != nil {
					t.Fatalf("%s dyn: %v", stage, err)
				}
				if len(got) != len(want) {
					t.Fatalf("%s exact parity len mismatch (q=%d filter=%v): got=%d want=%d", stage, q, filter, len(got), len(want))
				}
				for i := range want {
					if got[i].ID != want[i].ID || got[i].Revision != want[i].Revision || !reflect.DeepEqual(got[i].Payload, want[i].Payload) || math.Abs(got[i].Distance-want[i].Distance) > 1e-3 {
						t.Fatalf("%s hit %d mismatch (q=%d filter=%v): got=%+v want=%+v", stage, i, q, filter, got[i], want[i])
					}
				}
			}
		}
	}

	// Stage 1: 1 -> 2 split.
	t1, err := dyn.SplitShard(ctx, "index-0000")
	if err != nil || t1.Phase != PhaseDone || len(t1.Targets) != 2 {
		t.Fatalf("1->2 split failed: %+v err=%v", t1, err)
	}
	assertParity("after-1-to-2")

	// Stage 2: 2 -> 4 cascading splits on BOTH children!
	t2a, err := dyn.SplitShard(ctx, t1.Targets[0])
	if err != nil || t2a.Phase != PhaseDone {
		t.Fatalf("child0 split failed: %+v err=%v", t2a, err)
	}
	t2b, err := dyn.SplitShard(ctx, t1.Targets[1])
	if err != nil || t2b.Phase != PhaseDone {
		t.Fatalf("child1 split failed: %+v err=%v", t2b, err)
	}
	active4 := dyn.Routing().QueryShards(recs[0].Vector)
	if len(active4) != 4 {
		t.Fatalf("expected 4 active shards after cascading splits, got %v", active4)
	}
	assertParity("after-2-to-4")

	// Stage 3: Cross-shard vector moves (rotate every q0 vector to q3, delete some, resurrect some).
	var moves []Record
	for i := 0; i < 40; i++ {
		v := make([]float64, dim)
		v[0], v[1] = 20+rng.NormFloat64()*0.3, 20+rng.NormFloat64()*0.3
		moves = append(moves, Record{
			ID:       fmt.Sprintf("q0-%03d", i),
			Revision: 2,
			Vector:   v,
			Payload:  map[string]string{"quad": "3"},
		})
	}
	for i := 40; i < 60; i++ {
		moves = append(moves, Record{ID: fmt.Sprintf("q0-%03d", i), Revision: 2, Deleted: true})
	}
	if err := dyn.Apply(moves); err != nil {
		t.Fatal(err)
	}
	_ = oracle.Apply(moves)
	// Resurrect 5 deleted records at rev 3 in quadrant 2!
	var res []Record
	for i := 40; i < 45; i++ {
		v := make([]float64, dim)
		v[0], v[1] = 20, -20
		res = append(res, Record{ID: fmt.Sprintf("q0-%03d", i), Revision: 3, Vector: v, Payload: map[string]string{"quad": "2"}})
	}
	if err := dyn.Apply(res); err != nil {
		t.Fatal(err)
	}
	_ = oracle.Apply(res)
	assertParity("after-cross-shard-moves-and-resurrection")

	// Stage 4: Cascading 4 -> 3 -> 2 merges via SelectMergePair + MergeShards!
	for wantCount := 3; wantCount >= 2; wantCount-- {
		a, b, mc, ok := SelectMergePair(dyn.Routing(), dyn.LiveCounts(), 1000)
		if !ok {
			t.Fatalf("SelectMergePair failed at target=%d", wantCount)
		}
		mt, err := dyn.MergeShards(ctx, a, b, mc)
		if err != nil || mt.Phase != PhaseDone {
			t.Fatalf("merge %s+%s failed: %+v err=%v", a, b, mt, err)
		}
		if gotCount := len(dyn.Routing().QueryShards(recs[0].Vector)); gotCount != wantCount {
			t.Fatalf("expected %d active shards, got %d", wantCount, gotCount)
		}
		assertParity(fmt.Sprintf("after-merge-to-%d", wantCount))
	}
}

type failPutBlobs struct {
	*partitionBlobs
	failAtomic atomic.Bool
}

func (f *failPutBlobs) Put(ctx context.Context, bucket, key string, data []byte) error {
	if f.failAtomic.Load() {
		return errors.New("injected segment upload failure")
	}
	return f.partitionBlobs.Put(ctx, bucket, key, data)
}

// TestStep5MergeConcurrentDualDispatchAndAbortRollback tests:
//  1. Merge failure during BACKFILL (injected object upload error) triggers automatic
//     AbortTask rollback restoring both source shards to ShardActive with zero data loss.
//  2. Live Merge under concurrent readers + writers (including cross-shard updates & deletes)
//     passes -race with zero duplicates and 100% exact parity against ExactIndex.
func TestStep5MergeConcurrentDualDispatchAndAbortRollback(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(5502))
	const dim = 8
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 16
	cfg.Quantization = QuantF32
	segPolicy := SegmentPolicy{MaxGrowingNodes: 100, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
	topoPolicy := SplitMergePolicy{MaxShardNodes: 1000, MergeMaxNodes: 1000, MinSplitBalance: 0.20, MaxConcurrentTasks: 2, DrainGracePeriod: 2 * time.Millisecond}

	blobs := &failPutBlobs{partitionBlobs: partitionObjects().Client.(*partitionBlobs)}
	objects := &Objects{Client: blobs, Bucket: "test"}
	_ = objects.Ensure(ctx)

	routing, err := NewDynamicRouting(MetricL2, [][]float64{
		{-10, 0, 0, 0, 0, 0, 0, 0},
		{10, 0, 0, 0, 0, 0, 0, 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	dyn, err := NewDynamicShardedIndex(dim, cfg, segPolicy, topoPolicy, routing, nil, objects, "merge-stress/")
	if err != nil {
		t.Fatal(err)
	}
	defer dyn.Close()
	oracle := NewIndex(dim)

	seed := make([]Record, 160)
	for i := range seed {
		v := make([]float64, dim)
		v[0] = -10
		if i%2 == 1 {
			v[0] = 10
		}
		v[1] = rng.NormFloat64() * 0.4
		seed[i] = Record{ID: fmt.Sprintf("m-%04d", i), Revision: 1, Vector: v, Payload: map[string]string{"g": fmt.Sprint(i % 2)}}
	}
	if err := dyn.Apply(seed); err != nil {
		t.Fatal(err)
	}
	_ = oracle.Apply(seed)

	// Subtest 1: Inject upload failure during BACKFILL -> MergeShards must rollback cleanly!
	blobs.failAtomic.Store(true)
	if _, err := dyn.MergeShards(ctx, "index-0000", "index-0001", make([]float64, dim)); err == nil {
		t.Fatal("expected MergeShards to fail when segment upload fails")
	}
	blobs.failAtomic.Store(false)

	rAfterAbort := dyn.Routing()
	if s0, _ := rAfterAbort.ShardByID("index-0000"); s0.State != ShardActive || s0.TargetID != "" {
		t.Fatalf("index-0000 not restored to active after merge abort: %+v", s0)
	}
	if s1, _ := rAfterAbort.ShardByID("index-0001"); s1.State != ShardActive || s1.TargetID != "" {
		t.Fatalf("index-0001 not restored to active after merge abort: %+v", s1)
	}
	if got := dyn.TotalLive(); got != 160 {
		t.Fatalf("data lost during merge abort: got %d want 160", got)
	}

	// Subtest 2: Concurrent readers + writers + cross-shard updates during LIVE Merge under -race!
	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	var revSeq atomic.Uint64
	revSeq.Store(1)

	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			qVec := seed[id*5].Vector
			for !stop.Load() {
				hits, _, err := dyn.Search(Search{Vector: qVec, K: 10, MinVisible: &Token{ID: "m-0000", Revision: 1}})
				if err != nil {
					errCh <- err
					return
				}
				seen := map[string]bool{}
				for _, h := range hits {
					if seen[h.ID] {
						errCh <- fmt.Errorf("duplicate ID %s during concurrent merge", h.ID)
						return
					}
					seen[h.ID] = true
				}
			}
		}(r)
	}

	var oracleMu sync.Mutex
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			lrng := rand.New(rand.NewSource(int64(700 + worker)))
			for i := 0; i < 30; i++ {
				rev := revSeq.Add(1)
				v := make([]float64, dim)
				v[0] = -10
				if i%2 == 0 {
					v[0] = 10
				}
				v[1] = lrng.NormFloat64() * 0.2
				id := fmt.Sprintf("m-%04d", worker*30+i)
				rec := Record{ID: id, Revision: rev, Vector: v, Payload: map[string]string{"g": "updated"}}
				if i%6 == 0 {
					rec.Deleted = true
					rec.Vector = nil
				}
				if err := dyn.Apply([]Record{rec}); err != nil {
					errCh <- err
					return
				}
				oracleMu.Lock()
				_ = oracle.Apply([]Record{rec})
				oracleMu.Unlock()
				time.Sleep(time.Millisecond)
			}
		}(w)
	}

	task, err := dyn.MergeShards(ctx, "index-0000", "index-0001", make([]float64, dim))
	stop.Store(true)
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent merge error: %v", e)
	}
	if err != nil || task.Phase != PhaseDone {
		t.Fatalf("live concurrent merge failed: %+v err=%v", task, err)
	}
	if active := dyn.Routing().QueryShards(seed[0].Vector); len(active) != 1 || active[0] != task.Targets[0] {
		t.Fatalf("unexpected active shards post-merge: %v", active)
	}

	// Exact parity against oracle after concurrent merge!
	for _, qv := range [][]float64{seed[0].Vector, seed[1].Vector} {
		want, _ := oracle.Search(Search{Vector: qv, K: 20, Exact: true})
		got, _, err := dyn.Search(Search{Vector: qv, K: 20, Exact: true})
		if err != nil || len(got) != len(want) {
			t.Fatalf("post-concurrent-merge parity len mismatch: got=%d want=%d err=%v", len(got), len(want), err)
		}
		for i := range want {
			if got[i].ID != want[i].ID || got[i].Revision != want[i].Revision || !reflect.DeepEqual(got[i].Payload, want[i].Payload) || math.Abs(got[i].Distance-want[i].Distance) > 1e-3 {
				t.Fatalf("post-concurrent-merge hit %d mismatch: got=%+v want=%+v", i, got[i], want[i])
			}
		}
	}
}

// TestStep5DispatchDualWriteSplittingAndMerging verifies dispatch.go's
// eventTargets & eventBelongsTo under dynamic v2 ShardSplitting and ShardMerging.
func TestStep5DispatchDualWriteSplittingAndMerging(t *testing.T) {
	// 1. ShardSplitting: index-0000 splits into [index-0001 (left), index-0002 (right)].
	splitRoute := &ClusterRouting{
		Version:     3,
		NextShardID: 3,
		Shards: []ClusterShard{
			{ID: "index-0000", Centroid: []float64{0, 0}, State: ShardSplitting, Children: []IndexPartitionID{"index-0001", "index-0002"}, MinEpoch: 2},
			{ID: "index-0001", Centroid: []float64{-10, 0}, State: ShardBackfilling, ParentID: "index-0000", MinEpoch: 3},
			{ID: "index-0002", Centroid: []float64{10, 0}, State: ShardBackfilling, ParentID: "index-0000", MinEpoch: 3},
			{ID: "index-0003", Centroid: []float64{100, 0}, State: ShardActive, MinEpoch: 2},
		},
	}
	c := &ClusterService{
		PartitionedService: &PartitionedService{
			layout: PartitionLayout{Routing: splitRoute},
		},
	}

	evLeft := LogEvent{Sequence: 1, Record: Record{ID: "a", Revision: 1, Vector: []float64{-9, 0}}}
	if got := c.eventTargets(evLeft); !reflect.DeepEqual(got, []IndexPartitionID{"index-0000", "index-0001"}) {
		t.Fatalf("splitting left dual-dispatch mismatch: %v", got)
	}
	if !c.eventBelongsTo(evLeft, "index-0000") || !c.eventBelongsTo(evLeft, "index-0001") || c.eventBelongsTo(evLeft, "index-0002") {
		t.Fatal("eventBelongsTo wrong for splitting left event")
	}

	// Cross-cluster move from index-0003 into splitting index-0000 (right child) must hit [index-0000, index-0002, index-0003]!
	evMove := LogEvent{Sequence: 2, Record: Record{ID: "b", Revision: 2, Vector: []float64{8, 0}}, PreviousIndex: "index-0003"}
	if got := c.eventTargets(evMove); !reflect.DeepEqual(got, []IndexPartitionID{"index-0000", "index-0002", "index-0003"}) {
		t.Fatalf("splitting cross-cluster move targets mismatch: %v", got)
	}

	// Delete event must broadcast to ALL non-retired shards including backfilling children!
	evDel := LogEvent{Sequence: 3, Record: Record{ID: "a", Revision: 2, Deleted: true}}
	if got := c.eventTargets(evDel); len(got) != 4 {
		t.Fatalf("delete broadcast must include backfilling shards, got %v", got)
	}

	// 2. ShardMerging: index-0001 & index-0002 merge into index-0004.
	mergeRoute := &ClusterRouting{
		Version:     4,
		NextShardID: 5,
		Shards: []ClusterShard{
			{ID: "index-0001", Centroid: []float64{-10, 0}, State: ShardMerging, TargetID: "index-0004", MinEpoch: 3},
			{ID: "index-0002", Centroid: []float64{10, 0}, State: ShardMerging, TargetID: "index-0004", MinEpoch: 3},
			{ID: "index-0004", Centroid: []float64{0, 0}, State: ShardBackfilling, MinEpoch: 4},
		},
	}
	c.layout.Routing = mergeRoute
	evM1 := LogEvent{Sequence: 4, Record: Record{ID: "m1", Revision: 1, Vector: []float64{-9, 0}}}
	evM2 := LogEvent{Sequence: 5, Record: Record{ID: "m2", Revision: 1, Vector: []float64{9, 0}}}
	if got := c.eventTargets(evM1); !reflect.DeepEqual(got, []IndexPartitionID{"index-0001", "index-0004"}) {
		t.Fatalf("merging shard1 dual-dispatch mismatch: %v", got)
	}
	if got := c.eventTargets(evM2); !reflect.DeepEqual(got, []IndexPartitionID{"index-0002", "index-0004"}) {
		t.Fatalf("merging shard2 dual-dispatch mismatch: %v", got)
	}
}

func TestStep5CosineAndIPOnlineSplitMergeParity(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(5504))
	const dim = 16
	const n = 240
	recs := make([]Record, n)
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		// Two opposing angular cones for clean Cosine/IP split.
		if i%2 == 0 {
			v[0] = 5 + rng.NormFloat64()*0.3
			v[1] = 1 + rng.NormFloat64()*0.3
		} else {
			v[0] = -5 + rng.NormFloat64()*0.3
			v[1] = 1 + rng.NormFloat64()*0.3
		}
		for d := 2; d < dim; d++ {
			v[d] = rng.NormFloat64() * 0.2
		}
		recs[i] = Record{ID: fmt.Sprintf("ang-%03d", i), Revision: 1, Vector: v}
	}

	for _, tc := range []struct {
		metric string
		quant  string
		minRec int
	}{
		{MetricCosine, QuantSQ8, 8},
		{MetricIP, QuantF32, 9},
	} {
		t.Run(tc.metric+"-"+tc.quant, func(t *testing.T) {
			cfg := DefaultIndexConfig()
			cfg.Metric = tc.metric
			cfg.Quantization = tc.quant
			cfg.ExactThreshold = 16
			segPol := SegmentPolicy{MaxGrowingNodes: 150, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
			topoPol := SplitMergePolicy{MaxShardNodes: 1000, MergeMaxNodes: 1000, MinSplitBalance: 0.20, MaxConcurrentTasks: 2, DrainGracePeriod: 0}

			dyn, err := NewDynamicShardedIndex(dim, cfg, segPol, topoPol, nil, nil, nil, tc.metric+"/")
			if err != nil {
				t.Fatal(err)
			}
			defer dyn.Close()
			exact, err := NewExactIndexWithMetric(dim, tc.metric)
			if err != nil {
				t.Fatal(err)
			}
			if err := dyn.Apply(recs); err != nil {
				t.Fatal(err)
			}
			_ = exact.Apply(recs)

			// Split 1 -> 2.
			st, err := dyn.SplitShard(ctx, "index-0000")
			if err != nil || st.Phase != PhaseDone {
				t.Fatalf("split failed: %+v err=%v", st, err)
			}
			if tc.metric == MetricCosine {
				// Verify child centroids are unit-normalized for Cosine metric.
				r := dyn.Routing()
				for _, cid := range st.Targets {
					s, _ := r.ShardByID(cid)
					var norm float64
					for _, x := range s.Centroid {
						norm += x * x
					}
					if math.Abs(math.Sqrt(norm)-1.0) > 1e-6 {
						t.Fatalf("Cosine child centroid %s not normalized: norm=%f", cid, math.Sqrt(norm))
					}
				}
			}

			checkRecall := func(label string) {
				q := Search{Vector: recs[0].Vector, K: 10}
				want, _ := exact.Search(q)
				got, _, err := dyn.Search(q)
				if err != nil || len(got) != 10 {
					t.Fatalf("%s search failed: len=%d err=%v", label, len(got), err)
				}
				wantSet := map[string]bool{}
				for _, h := range want {
					wantSet[h.ID] = true
				}
				overlap := 0
				for _, h := range got {
					if wantSet[h.ID] {
						overlap++
					}
				}
				if overlap < tc.minRec {
					t.Fatalf("%s low %s/%s recall@10: %d/10", label, tc.metric, tc.quant, overlap)
				}
			}
			checkRecall("post-split")

			// Merge 2 -> 1.
			a, b, mc, ok := SelectMergePair(dyn.Routing(), dyn.LiveCounts(), 1000)
			if !ok {
				t.Fatal("SelectMergePair failed")
			}
			mt, err := dyn.MergeShards(ctx, a, b, mc)
			if err != nil || mt.Phase != PhaseDone {
				t.Fatalf("merge failed: %+v err=%v", mt, err)
			}
			checkRecall("post-merge")
		})
	}
}

func TestStep5TopologyLimitsConflictsAndQuotaSemaphore(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 8
	segPol := DefaultSegmentPolicy()
	topoPol := SplitMergePolicy{MaxShardNodes: 100, MergeMaxNodes: 100, MinSplitBalance: 0.20, MaxConcurrentTasks: 1, DrainGracePeriod: 0}

	routing, err := NewDynamicRouting(MetricL2, [][]float64{{-10, 0}, {10, 0}})
	if err != nil {
		t.Fatal(err)
	}
	dyn, err := NewDynamicShardedIndex(2, cfg, segPol, topoPol, routing, nil, nil, "limits/")
	if err != nil {
		t.Fatal(err)
	}
	defer dyn.Close()

	// Seed both shards with splittable bimodal pairs.
	var recs []Record
	for i := 0; i < 20; i++ {
		recs = append(recs,
			Record{ID: fmt.Sprintf("a-%d", i), Revision: 1, Vector: []float64{-10, float64(i%2)*10 - 5}},
			Record{ID: fmt.Sprintf("b-%d", i), Revision: 1, Vector: []float64{10, float64(i%2)*10 - 5}},
		)
	}
	if err := dyn.Apply(recs); err != nil {
		t.Fatal(err)
	}

	// 1. MaxConcurrentTasks=1 must reject second concurrent PrepareSplit with ErrConflict.
	t1, _, _, err := dyn.PrepareSplit(ctx, "index-0000")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := dyn.PrepareSplit(ctx, "index-0001"); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict when MaxConcurrentTasks=1 reached, got %v", err)
	}
	// Self-merge must be rejected.
	if _, err := dyn.MergeShards(ctx, "index-0001", "index-0001", []float64{10, 0}); err == nil {
		t.Fatal("self-merge accepted")
	}
	// Abort t1 -> now index-0000 can complete SplitShard, and AbortTask after PhaseDone must fail.
	if err := dyn.AbortTask(t1.ID, errors.New("cancel")); err != nil {
		t.Fatal(err)
	}
	doneTask, err := dyn.SplitShard(ctx, "index-0000")
	if err != nil || doneTask.Phase != PhaseDone {
		t.Fatalf("split after abort failed: %+v err=%v", doneTask, err)
	}
	if err := dyn.AbortTask(doneTask.ID, errors.New("too late")); err == nil {
		t.Fatal("AbortTask succeeded after PhaseDone")
	}
	// Splitting retired index-0000 must be rejected.
	if _, err := dyn.SplitShard(ctx, "index-0000"); err == nil {
		t.Fatal("splitting retired shard succeeded")
	}

	// 2. TenantLimiter MaxConcurrentQueries semaphore & MaxMemoryBytes quota.
	lim := NewTenantLimiter()
	q := DefaultTenantQuota()
	q.MaxConcurrentQueries = 2
	q.MaxMemoryBytes = 1024
	lim.Configure("t-sem", q)

	rel1, err := lim.AcquireRead("t-sem")
	if err != nil {
		t.Fatal(err)
	}
	rel2, err := lim.AcquireRead("t-sem")
	if err != nil {
		t.Fatal(err)
	}
	// 3rd concurrent query must be rejected with ErrRateLimited!
	if _, err := lim.AcquireRead("t-sem"); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited on 3rd concurrent query, got %v", err)
	}
	rel1()
	rel3, err := lim.AcquireRead("t-sem")
	if err != nil {
		t.Fatalf("expected query slot available after release, got %v", err)
	}
	rel2()
	rel3()

	// MaxMemoryBytes quota rejects upsert > 1024 bytes, but DELETE always bypasses!
	if err := lim.CheckStorageQuota("t-sem", 1, 900, 1, 200, false); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on memory limit, got %v", err)
	}
	if err := lim.CheckStorageQuota("t-sem", 1, 900, 0, 0, true); err != nil {
		t.Fatalf("DELETE must bypass memory quota, got %v", err)
	}
}
