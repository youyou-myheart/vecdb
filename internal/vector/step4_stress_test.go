package vector

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStep4EmptySegmentAndAllDeadCompaction(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 8
	policy := SegmentPolicy{
		MaxGrowingNodes:   10,
		SealStaleRatio:    0.30,
		MaxSealedSegments: 2,
		CompactLiveRatio:  0.50,
	}
	si, err := NewSegmentedIndex(4, cfg, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer si.Close()

	// 1. Insert 20 records, then delete ALL 20 before sealing -> sealing produces an empty segment.
	recs := make([]Record, 20)
	dels := make([]Record, 20)
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("e-%02d", i)
		recs[i] = Record{ID: id, Revision: 1, Vector: []float64{float64(i), 1, 0, 0}}
		dels[i] = Record{ID: id, Revision: 2, Deleted: true}
	}
	if err := si.Apply(recs); err != nil {
		t.Fatal(err)
	}
	if err := si.Apply(dels); err != nil {
		t.Fatal(err)
	}
	if _, _, err := si.SealNow(ctx); err != nil {
		t.Fatalf("SealNow on all-deleted growing failed: %v", err)
	}
	hits, err := si.Search(Search{Vector: []float64{0, 1, 0, 0}, K: 5})
	if err != nil || len(hits) != 0 {
		t.Fatalf("expected 0 hits after sealing all-deleted records, got %v err=%v", hits, err)
	}

	// 2. Now seal 2 live segments, then delete 100% of their records, then run CompactNow:
	//    BuildCompaction returns nil bytes, ApplyCompaction drops all dead segments cleanly.
	for round := 0; round < 2; round++ {
		batch := make([]Record, 15)
		for i := 0; i < 15; i++ {
			id := fmt.Sprintf("dead-%d-%02d", round, i)
			batch[i] = Record{ID: id, Revision: 1, Vector: []float64{float64(i), float64(round), 0, 0}}
		}
		if err := si.Apply(batch); err != nil {
			t.Fatal(err)
		}
		if _, _, err := si.SealNow(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var killAll []Record
	for round := 0; round < 2; round++ {
		for i := 0; i < 15; i++ {
			killAll = append(killAll, Record{ID: fmt.Sprintf("dead-%d-%02d", round, i), Revision: 2, Deleted: true})
		}
	}
	if err := si.Apply(killAll); err != nil {
		t.Fatal(err)
	}
	plan, _, err := si.CompactNow(ctx)
	if err != nil {
		t.Fatalf("CompactNow all-dead failed: %v", err)
	}
	if len(plan.DropSegmentIDs) < 2 {
		t.Fatalf("expected dead segments dropped, got plan=%+v", plan)
	}
	st := si.Stats()
	if st.Live != 0 || st.SealedLive != 0 || st.SealedTotal != 0 {
		t.Fatalf("expected zero live/total sealed nodes after all-dead compaction, got %+v", st)
	}
}

// TestStep4MultiCycleChurnFuzzParity runs 15 rounds of randomized inserts,
// updates, deletes, resurrections, stale duplicate revisions, Freeze/Seal with
// concurrent shadowing writes, LSM Compaction, and Checkpoint Restore, asserting
// 100% exact parity against ExactIndex after every single cycle.
func TestStep4MultiCycleChurnFuzzParity(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(20261203))
	const dim = 12
	const keySpace = 200
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 16
	policy := SegmentPolicy{
		MaxGrowingNodes:   60,
		SealStaleRatio:    0.25,
		MaxSealedSegments: 3,
		CompactLiveRatio:  0.55,
	}

	si, err := NewSegmentedIndex(dim, cfg, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer si.Close()
	oracle := NewIndex(dim)
	revOf := map[string]uint64{}
	objects := partitionObjects()
	_ = objects.Ensure(ctx)

	randVec := func() []float64 {
		v := make([]float64, dim)
		for d := range v {
			v[d] = rng.NormFloat64()
		}
		return v
	}
	tags := []string{"red", "green", "blue", "gold"}

	verifyParity := func(step string) {
		t.Helper()
		qVec := randVec()
		for _, q := range []Search{
			{Vector: qVec, K: 15, Exact: true},
			{Vector: qVec, K: 15, Exact: true, Filter: map[string]string{"color": "red"}},
			{Vector: qVec, K: 15, Exact: true, Filter: map[string]string{"color": "blue", "tier": "1"}},
		} {
			want, err := oracle.Search(q)
			if err != nil {
				t.Fatalf("%s oracle search: %v", step, err)
			}
			got, err := si.Search(q)
			if err != nil {
				t.Fatalf("%s segmented search: %v", step, err)
			}
			if !reflect.DeepEqual(want, got) {
				t.Fatalf("%s exact parity mismatch (filter=%v): got len=%d want len=%d\ngot=%v\nwant=%v",
					step, q.Filter, len(got), len(want), got[:min(3, len(got))], want[:min(3, len(want))])
			}
		}
		// Verify Snapshot equality too.
		wantSnap := oracle.Snapshot()
		gotSnap, err := si.Snapshot()
		if err != nil {
			t.Fatalf("%s snapshot error: %v", step, err)
		}
		if !reflect.DeepEqual(wantSnap, gotSnap) {
			t.Fatalf("%s snapshot mismatch: got=%d want=%d", step, len(gotSnap), len(wantSnap))
		}
	}

	for cycle := 1; cycle <= 15; cycle++ {
		var batch []Record
		for j := 0; j < 45; j++ {
			id := fmt.Sprintf("k-%03d", rng.Intn(keySpace))
			op := rng.Intn(10)
			if op == 0 && revOf[id] > 0 {
				// Inject stale older revision (must be ignored by both oracle and SegmentedIndex!).
				batch = append(batch, Record{ID: id, Revision: revOf[id], Vector: randVec(), Payload: map[string]string{"color": "stale"}})
				continue
			}
			revOf[id]++
			if op <= 2 {
				// Delete (may later be resurrected at higher revision!).
				batch = append(batch, Record{ID: id, Revision: revOf[id], Deleted: true})
			} else {
				batch = append(batch, Record{
					ID:       id,
					Revision: revOf[id],
					Vector:   randVec(),
					Payload:  map[string]string{"color": tags[rng.Intn(len(tags))], "tier": fmt.Sprint(rng.Intn(3))},
				})
			}
		}
		if err := si.Apply(batch); err != nil {
			t.Fatalf("cycle %d apply: %v", cycle, err)
		}
		if err := oracle.Apply(batch); err != nil {
			t.Fatalf("cycle %d oracle apply: %v", cycle, err)
		}
		verifyParity(fmt.Sprintf("cycle-%d-apply", cycle))

		if si.NeedsSeal() {
			freezeID, liveRecs, err := si.Freeze()
			if err != nil {
				t.Fatalf("cycle %d freeze: %v", cycle, err)
			}
			// Inject concurrent shadowing writes while Freezing is sealing!
			var shadow []Record
			for j := 0; j < 10; j++ {
				id := fmt.Sprintf("k-%03d", rng.Intn(keySpace))
				revOf[id]++
				if j%2 == 0 {
					shadow = append(shadow, Record{ID: id, Revision: revOf[id], Deleted: true})
				} else {
					shadow = append(shadow, Record{ID: id, Revision: revOf[id], Vector: randVec(), Payload: map[string]string{"color": "red", "tier": "1"}})
				}
			}
			if err := si.Apply(shadow); err != nil {
				t.Fatal(err)
			}
			_ = oracle.Apply(shadow)
			verifyParity(fmt.Sprintf("cycle-%d-during-freezing", cycle))

			segBytes, err := si.BuildSealed(ctx, freezeID, liveRecs)
			if err != nil {
				t.Fatal(err)
			}
			m, err := objects.SaveSegment(ctx, "fuzz/", dim, segBytes, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := si.MountSealed(freezeID, m, segBytes); err != nil {
				t.Fatal(err)
			}
			verifyParity(fmt.Sprintf("cycle-%d-post-seal", cycle))
		}

		if si.NeedsCompaction() {
			plan := si.PlanCompaction()
			data, err := si.BuildCompaction(ctx, plan)
			if err != nil {
				t.Fatal(err)
			}
			var m Manifest
			if len(data) > 0 {
				m, err = objects.SaveSegment(ctx, "fuzz/", dim, data, nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err := si.ApplyCompaction(plan.DropSegmentIDs, plan.NewSegmentID, m, data); err != nil {
				t.Fatal(err)
			}
			verifyParity(fmt.Sprintf("cycle-%d-post-compact", cycle))
		}

		if cycle%5 == 0 {
			cp, err := si.ExportCheckpoint()
			if err != nil {
				t.Fatal(err)
			}
			restored, err := RestoreSegmentedIndex(ctx, cp, policy, nil, func(ctx context.Context, m Manifest) ([]byte, error) {
				p := filepath.Join(t.TempDir(), "r.vseg")
				if err := objects.DownloadSegmentToFile(ctx, m, p); err != nil {
					return nil, err
				}
				return os.ReadFile(p)
			})
			if err != nil {
				t.Fatalf("cycle %d restore: %v", cycle, err)
			}
			si.Close()
			si = restored
			verifyParity(fmt.Sprintf("cycle-%d-post-restore", cycle))
		}
	}
}

func TestStep4ConcurrentReadsWritesFreezeSealCompactRace(t *testing.T) {
	ctx := context.Background()
	const dim = 16
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 16
	cfg.Quantization = QuantSQ8
	policy := SegmentPolicy{
		MaxGrowingNodes:   80,
		SealStaleRatio:    0.30,
		MaxSealedSegments: 3,
		CompactLiveRatio:  0.50,
	}
	cache, err := NewSegmentCache("")
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	si, err := NewSegmentedIndex(dim, cfg, policy, cache)
	if err != nil {
		t.Fatal(err)
	}

	// Seed initial 120 records.
	seedRng := rand.New(rand.NewSource(55))
	seed := make([]Record, 120)
	for i := range seed {
		v := make([]float64, dim)
		for d := range v {
			v[d] = seedRng.NormFloat64()
		}
		seed[i] = Record{ID: fmt.Sprintf("r-%03d", i), Revision: 1, Vector: v, Payload: map[string]string{"g": fmt.Sprint(i % 4)}}
	}
	if err := si.Apply(seed); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	var revCounter atomic.Uint64
	revCounter.Store(1)

	// 8 concurrent readers (unfiltered + filtered).
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			lrng := rand.New(rand.NewSource(int64(worker + 100)))
			qVec := make([]float64, dim)
			for !stop.Load() {
				for d := range qVec {
					qVec[d] = lrng.NormFloat64()
				}
				q := Search{Vector: qVec, K: 10}
				if worker%2 == 0 {
					q.Filter = map[string]string{"g": fmt.Sprint(worker % 4)}
				}
				hits, err := si.Search(q)
				if err != nil {
					errCh <- err
					return
				}
				seen := make(map[string]bool, len(hits))
				for _, h := range hits {
					if seen[h.ID] {
						errCh <- fmt.Errorf("duplicate ID %s in concurrent search", h.ID)
						return
					}
					seen[h.ID] = true
				}
			}
		}(r)
	}

	// 2 concurrent writers mutating/deleting records.
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			lrng := rand.New(rand.NewSource(int64(worker + 500)))
			for i := 0; i < 60; i++ {
				rev := revCounter.Add(1)
				id := fmt.Sprintf("r-%03d", lrng.Intn(220))
				v := make([]float64, dim)
				for d := range v {
					v[d] = lrng.NormFloat64()
				}
				rec := Record{ID: id, Revision: rev, Vector: v, Payload: map[string]string{"g": fmt.Sprint(i % 4)}}
				if i%7 == 0 {
					rec.Deleted = true
					rec.Vector = nil
				}
				if err := si.Apply([]Record{rec}); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}

	// 1 lifecycle worker running Freeze->Seal and CompactNow concurrently!
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 6; i++ {
			if si.NeedsSeal() {
				if _, _, err := si.SealNow(ctx); err != nil {
					errCh <- err
					return
				}
			}
			if si.NeedsCompaction() {
				if _, _, err := si.CompactNow(ctx); err != nil {
					errCh <- err
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
		stop.Store(true)
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent race stress error: %v", err)
	}
	if err := si.Close(); err != nil {
		t.Fatal(err)
	}
	if cache.CachedFiles() != 0 {
		t.Fatalf("leaked %d cached segment files after concurrent stress", cache.CachedFiles())
	}
}

func TestStep4ClusterCompactDataPartitionWALEndToEnd(t *testing.T) {
	ctx := context.Background()
	f := newGraphFixture(t)
	route := &ClusterRouting{Version: 1, Centers: [][]float64{{-10, 0}, {10, 0}}}
	layout := PartitionLayout{
		DataPartitions: 1,
		Routing:        route,
		Bindings: []PartitionBinding{
			{Index: "index-0000", Data: 0},
			{Index: "index-0001", Data: 0},
		},
	}
	f.r.routing = route
	f.r.packed = &packedStore{count: 1}

	c := &ClusterService{
		root:        f.r,
		coordinator: f.c,
		objects:     f.objects,
		PartitionedService: &PartitionedService{
			layout:    layout,
			data:      map[DataPartitionID]*Repository{0: f.r},
			dimension: 2,
		},
	}

	// Write 10 WAL batches (10 LSNs each = 100 LSNs total).
	walMem := &dataWALMemory{
		latest: map[string]Record{},
		state:  mutationBatchState{routing: route, records: map[string]uint64{}, lastCluster: map[string]IndexPartitionID{}, receipts: map[string]receipt{}},
	}
	for bNum := uint64(1); bNum <= 10; bNum++ {
		batch := mutationLogBatch{Number: bNum, WALOnly: true, First: (bNum-1)*10 + 1}
		for j := 0; j < 10; j++ {
			seq := batch.First + uint64(j)
			rec := Record{ID: fmt.Sprintf("w-%03d", seq), Revision: 1, Vector: []float64{-10, 0}}
			batch.Entries = append(batch.Entries, mutationLogEntry{RequestID: fmt.Sprintf("q-%03d", seq), Digest: "d", Record: rec})
			walMem.state.end = seq
			walMem.state.number = bNum
		}
		walMem.apply(batch)
		raw, _ := json.Marshal(batch)
		tx, _ := f.r.begin()
		_ = tx.Set(dataWAL(f.r.Prefix).Key(bNum), raw)
		_ = tx.Commit(ctx)
	}
	nowMS := time.Now().UnixMilli()
	if err := f.r.SaveDataCheckpoint(ctx, walMem.SnapshotDataCheckpoint(route, nowMS)); err != nil {
		t.Fatal(err)
	}

	// Seed index-0000 CheckpointSources["0"]=80 and index-0001 CheckpointSources["0"]=40 (lagging!).
	setIndexCheckpoint := func(idx IndexPartitionID, lsn uint64) {
		j := graphJournal{c: f.c, id: idx}
		tx, _ := f.r.begin()
		h, _ := j.headIn(ctx, tx)
		h.CheckpointSources = map[string]uint64{"0": lsn}
		_ = putJSON(tx, j.key("head"), h)
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	setIndexCheckpoint("index-0000", 80)
	setIndexCheckpoint("index-0001", 40)

	// Safe watermark must be min(100, 80, 40) = 40 -> only batches 1..4 deleted!
	rep1, err := c.CompactDataPartitionWAL(ctx, 0, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if rep1.SafeLSN != 40 || rep1.DeletedBatches != 4 || rep1.NewFloor != 40 {
		t.Fatalf("expected safeLSN=40 deleted=4, got %+v", rep1)
	}

	// Advance lagging index-0001 to 90 -> safe watermark becomes min(100, 80, 90) = 80 -> batches 5..8 deleted!
	setIndexCheckpoint("index-0001", 90)
	rep2, err := c.CompactDataPartitionWAL(ctx, 0, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.SafeLSN != 80 || rep2.DeletedBatches != 4 || rep2.NewFloor != 80 {
		t.Fatalf("expected safeLSN=80 deleted=4, got %+v", rep2)
	}
	// Batches 9 and 10 (LSNs 81..100) must still exist!
	tx, _ := f.r.begin()
	for _, bNum := range []uint64{9, 10} {
		if _, err := tx.Get(ctx, dataWAL(f.r.Prefix).Key(bNum)); err != nil {
			t.Fatalf("batch %d above safeLSN=80 was wrongly deleted: %v", bNum, err)
		}
	}
	_ = tx.Rollback()
}

func TestStep4DownloadSegmentStreamingAndFailureCleanup(t *testing.T) {
	ctx := context.Background()
	objects := partitionObjects()
	_ = objects.Ensure(ctx)

	cfg := DefaultIndexConfig()
	raw, err := BuildSealedSegmentBytes(1, 4, cfg, []Record{{ID: "a", Revision: 1, Vector: []float64{1, 0, 0, 0}}})
	if err != nil {
		t.Fatal(err)
	}
	m, err := objects.SaveSegment(ctx, "dl/", 4, raw, nil)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	badManifests := []Manifest{
		{Key: m.Key, Size: m.Size, SHA256: "0000000000000000000000000000000000000000000000000000000000000000", Format: SegmentFormatV1},
		{Key: m.Key, Size: m.Size - 1, SHA256: m.SHA256, Format: SegmentFormatV1},
		{Key: "dl/missing.vseg", Size: m.Size, SHA256: m.SHA256, Format: SegmentFormatV1},
	}
	for i, bad := range badManifests {
		dst := filepath.Join(dir, fmt.Sprintf("fail-%d.vseg", i))
		if err := objects.DownloadSegmentToFile(ctx, bad, dst); err == nil {
			t.Fatalf("case %d: expected DownloadSegmentToFile failure", i)
		}
		if _, statErr := os.Stat(dst); !os.IsNotExist(statErr) {
			t.Fatalf("case %d: destination file left behind after failed download", i)
		}
		if _, statErr := os.Stat(dst + ".dl"); !os.IsNotExist(statErr) {
			t.Fatalf("case %d: temp .dl file leaked after failed download", i)
		}
	}
}

func TestStep4SegmentedIndexMultiMetricAndQuantization(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(616))
	const dim = 24
	const n = 300
	recs := make([]Record, n)
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		for d := range v {
			v[d] = rng.NormFloat64() * float64(1+(i%4))
		}
		recs[i] = Record{ID: fmt.Sprintf("mm-%03d", i), Revision: 1, Vector: v, Payload: map[string]string{"cat": fmt.Sprint(i % 3)}}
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
			policy := SegmentPolicy{MaxGrowingNodes: 100, SealStaleRatio: 0.3, MaxSealedSegments: 2, CompactLiveRatio: 0.5}
			si, err := NewSegmentedIndex(dim, cfg, policy, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer si.Close()
			exact, err := NewExactIndexWithMetric(dim, tc.metric)
			if err != nil {
				t.Fatal(err)
			}
			_ = exact.Apply(recs)

			// Insert across 2 sealed segments + 1 growing segment.
			for start := 0; start < n; start += 100 {
				if err := si.Apply(recs[start : start+100]); err != nil {
					t.Fatal(err)
				}
				if start < 200 {
					if _, _, err := si.SealNow(ctx); err != nil {
						t.Fatal(err)
					}
				}
			}
			q := Search{Vector: recs[12].Vector, K: 10}
			want, _ := exact.Search(q)
			got, err := si.Search(q)
			if err != nil || len(got) != 10 {
				t.Fatalf("search failed: len=%d err=%v", len(got), err)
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
				t.Fatalf("low %s/%s segmented recall@10: %d/10", tc.metric, tc.quant, overlap)
			}
		})
	}
}

// BenchmarkStep4HeadToHead compares legacy monolithic JSON+Base64 snapshot restore
// and search against binary .vseg mmap open and multi-segment SegmentedIndex search.
func BenchmarkStep4HeadToHead(b *testing.B) {
	ctx := context.Background()
	records := dataset(10000, 128)
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 64

	// Legacy monolithic HNSWIndex snapshot + restore benchmark.
	mono, err := NewHNSWIndex(128, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer mono.graph.Close()
	if err := mono.Apply(records); err != nil {
		b.Fatal(err)
	}
	snap, err := mono.ExportState()
	if err != nil {
		b.Fatal(err)
	}
	snapJSON, err := json.Marshal(snap)
	if err != nil {
		b.Fatal(err)
	}

	// Binary .vseg segment (f32) built from the exact same 10,000 records.
	cfgF32 := cfg
	cfgF32.Quantization = QuantF32
	vsegRaw, err := BuildSealedSegmentBytes(1, 128, cfgF32, records)
	if err != nil {
		b.Fatal(err)
	}
	vsegPath := filepath.Join(b.TempDir(), "10k-f32.vseg")
	if err := WriteSealedSegmentFile(vsegPath, vsegRaw); err != nil {
		b.Fatal(err)
	}
	b.Logf("10k×128d snapshot size: legacy JSON+Base64=%d bytes vs .vseg(f32)=%d bytes (%.2fx smaller)",
		len(snapJSON), len(vsegRaw), float64(len(snapJSON))/float64(len(vsegRaw)))

	b.Run("restore-legacy-json-base64", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			var decoded IndexSnapshot
			if err := json.Unmarshal(snapJSON, &decoded); err != nil {
				b.Fatal(err)
			}
			idx, err := RestoreHNSW(decoded)
			if err != nil {
				b.Fatal(err)
			}
			idx.graph.Close()
		}
	})

	b.Run("restore-vseg-mmap-f32", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			seg, err := OpenSealedSegment(vsegPath, cfgF32)
			if err != nil {
				b.Fatal(err)
			}
			_ = seg.Close()
		}
	})

	// Multi-segment SegmentedIndex (4 sealed mmap segments of 2,250 + 1 growing of 1,000 = 10,000 total).
	policy := SegmentPolicy{MaxGrowingNodes: 2500, SealStaleRatio: 0.30, MaxSealedSegments: 8, CompactLiveRatio: 0.50}
	si, err := NewSegmentedIndex(128, cfgF32, policy, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer si.Close()
	for s := 0; s < 4; s++ {
		if err := si.Apply(records[s*2250 : (s+1)*2250]); err != nil {
			b.Fatal(err)
		}
		if _, _, err := si.SealNow(ctx); err != nil {
			b.Fatal(err)
		}
	}
	if err := si.Apply(records[9000:]); err != nil {
		b.Fatal(err)
	}

	qUnf := Search{Vector: records[100].Vector, K: 10}
	qFilt := Search{Vector: records[3].Vector, K: 10, Filter: map[string]string{"group": "3"}}

	b.Run("search-monolithic-hnsw-unfiltered", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _ = mono.Search(qUnf)
		}
	})
	b.Run("search-segmented-4sealed-1growing-unfiltered", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _ = si.Search(qUnf)
		}
	})
	b.Run("search-monolithic-hnsw-filtered-10pct", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _ = mono.Search(qFilt)
		}
	})
	b.Run("search-segmented-4sealed-1growing-filtered-10pct", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _ = si.Search(qFilt)
		}
	})
}
