package vector

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestStep4ASealedSegmentFormatMmapAndCorruption(t *testing.T) {
	rng := rand.New(rand.NewSource(404))
	const n = 400
	const dim = 32
	recs := make([]Record, n)
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		for d := range v {
			v[d] = rng.NormFloat64()
		}
		recs[i] = Record{
			ID:       fmt.Sprintf("seg-%04d", i),
			Revision: 1,
			Vector:   v,
			Payload:  map[string]string{"grp": fmt.Sprint(i % 5)},
		}
	}
	// Include a deleted record to verify BuildSealedSegmentBytes physically strips tombstones.
	recsWithDelete := append(append([]Record(nil), recs...), Record{ID: "seg-0005", Revision: 2, Deleted: true})

	dir := t.TempDir()
	for _, tc := range []struct {
		metric string
		quant  string
		minRec int
	}{
		{MetricL2, QuantF64, 9},
		{MetricL2, QuantF32, 9},
		{MetricL2, QuantSQ8, 8},
		{MetricCosine, QuantF32, 9},
		{MetricCosine, QuantSQ8, 8},
		{MetricIP, QuantF64, 9},
	} {
		t.Run(tc.metric+"-"+tc.quant, func(t *testing.T) {
			cfg := DefaultIndexConfig()
			cfg.Metric = tc.metric
			cfg.Quantization = tc.quant
			cfg.ExactThreshold = 32
			raw, err := BuildSealedSegmentBytes(7, dim, cfg, recsWithDelete)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, tc.metric+"-"+tc.quant+".vseg")
			if err := WriteSealedSegmentFile(path, raw); err != nil {
				t.Fatal(err)
			}
			seg, err := OpenSealedSegment(path, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer seg.Close()

			if seg.TotalNodes() != n-1 || seg.LiveNodes() != n-1 {
				t.Fatalf("expected %d live nodes (tombstone stripped), got total=%d live=%d", n-1, seg.TotalNodes(), seg.LiveNodes())
			}

			exact, err := NewExactIndexWithMetric(dim, tc.metric)
			if err != nil {
				t.Fatal(err)
			}
			_ = exact.Apply(recsWithDelete)

			// Unfiltered search parity.
			q := Search{Vector: recs[10].Vector, K: 10}
			want, _ := exact.Search(q)
			got, stats, err := seg.Search(q, cfg.ExactThreshold)
			if err != nil || stats.Plan != "hnsw" || len(got) != 10 {
				t.Fatalf("mmap search failed: stats=%+v len=%d err=%v", stats, len(got), err)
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
				t.Fatalf("low mmap segment recall@10 for %s/%s: %d/10", tc.metric, tc.quant, overlap)
			}

			// Inline filtered search on mmap segment (20% selectivity = ~80 > ExactThreshold=32).
			qf := Search{Vector: recs[10].Vector, K: 10, Filter: map[string]string{"grp": "0"}}
			gotF, statsF, err := seg.Search(qf, cfg.ExactThreshold)
			if err != nil || statsF.Plan != "hnsw" || len(gotF) != 10 {
				t.Fatalf("filtered mmap search failed: stats=%+v len=%d err=%v", statsF, len(gotF), err)
			}
			for _, h := range gotF {
				if h.Payload["grp"] != "0" {
					t.Fatalf("returned non-matching hit: %+v", h)
				}
			}

			// MaskID in O(1) must immediately exclude masked ID from future searches.
			maskedID := got[0].ID
			if !seg.MaskID(maskedID) {
				t.Fatalf("MaskID(%s) returned false", maskedID)
			}
			gotAfter, _, err := seg.Search(q, cfg.ExactThreshold)
			if err != nil {
				t.Fatal(err)
			}
			for _, h := range gotAfter {
				if h.ID == maskedID {
					t.Fatalf("masked ID %s still returned by search", maskedID)
				}
			}
		})
	}

	// Verify corruption detection (header CRC, body SHA-256, footer magic, truncation).
	cfg := DefaultIndexConfig()
	good, err := BuildSealedSegmentBytes(1, dim, cfg, recs[:50])
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func([]byte) []byte{
		"header-crc": func(b []byte) []byte { c := append([]byte(nil), b...); c[12] ^= 0xff; return c },
		"body-sha":   func(b []byte) []byte { c := append([]byte(nil), b...); c[200] ^= 0x01; return c },
		"footer":     func(b []byte) []byte { c := append([]byte(nil), b...); c[len(c)-1] ^= 0xff; return c },
		"truncated":  func(b []byte) []byte { return b[:64] },
	} {
		t.Run("corrupt-"+name, func(t *testing.T) {
			p := filepath.Join(dir, "bad-"+name+".vseg")
			if err := os.WriteFile(p, mutate(good), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenSealedSegment(p, cfg); err == nil {
				t.Fatalf("accepted corrupted segment (%s)", name)
			}
		})
	}
}

func TestStep4BSegmentedIndexFreezeSealReplicationAndCheckpoint(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(777))
	const dim = 16
	makeVec := func() []float64 {
		v := make([]float64, dim)
		for d := range v {
			v[d] = rng.NormFloat64()
		}
		return v
	}

	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 16
	cfg.Quantization = QuantF32
	policy := SegmentPolicy{MaxGrowingNodes: 100, SealStaleRatio: 0.30, MaxSealedSegments: 8, CompactLiveRatio: 0.50}

	leader, err := NewSegmentedIndex(dim, cfg, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	follower, err := NewSegmentedIndex(dim, cfg, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()

	objects := partitionObjects()
	_ = objects.Ensure(ctx)

	// 1. Hot batch 1 replicated via deterministic Growing GraphDelta patches.
	batch1 := make([]Record, 120)
	for i := range batch1 {
		batch1[i] = Record{ID: fmt.Sprintf("k-%04d", i), Revision: 1, Vector: makeVec(), Payload: map[string]string{"t": "b1"}}
	}
	d1, err := leader.GenerateDelta(batch1)
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.PrepareDelta(d1); err != nil {
		t.Fatal(err)
	}
	if err := leader.ApplyDelta(d1, false); err != nil {
		t.Fatal(err)
	}
	if err := follower.ApplyDelta(d1, false); err != nil {
		t.Fatal(err)
	}
	if !leader.NeedsSeal() {
		t.Fatal("expected NeedsSeal() == true after 120 growing nodes > MaxGrowingNodes(100)")
	}

	// 2. Non-blocking Freeze -> concurrent writes to new Growing while Freezing builds .vseg!
	freezeID, liveRecs, err := leader.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	followerFreezeID, _, err := follower.Freeze()
	if err != nil || followerFreezeID != freezeID {
		t.Fatalf("follower freeze mismatch: %d vs %d err=%v", followerFreezeID, freezeID, err)
	}

	// While Freezing is sealing, update k-0000 to rev2, delete k-0001 at rev2, and insert k-0200!
	concurrentBatch := []Record{
		{ID: "k-0000", Revision: 2, Vector: batch1[0].Vector, Payload: map[string]string{"t": "updated"}},
		{ID: "k-0001", Revision: 2, Deleted: true},
		{ID: "k-0200", Revision: 1, Vector: makeVec(), Payload: map[string]string{"t": "new"}},
	}
	d2, err := leader.GenerateDelta(concurrentBatch)
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.ApplyDelta(d2, false); err != nil {
		t.Fatal(err)
	}
	if err := follower.ApplyDelta(d2, false); err != nil {
		t.Fatal(err)
	}

	// Build .vseg offline, upload via SaveSegment (binary, no JSON/Base64), mount on Leader & Follower!
	segBytes, err := leader.BuildSealed(ctx, freezeID, liveRecs)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := objects.SaveSegment(ctx, "ns/", dim, segBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.MountSealed(freezeID, manifest, segBytes); err != nil {
		t.Fatal(err)
	}
	// Follower downloads via streaming DownloadSegmentToFile and mounts with ZERO graph-build CPU.
	dlPath := filepath.Join(t.TempDir(), "follower.vseg")
	if err := objects.DownloadSegmentToFile(ctx, manifest, dlPath); err != nil {
		t.Fatal(err)
	}
	dlBytes, err := os.ReadFile(dlPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := follower.MountSealed(freezeID, manifest, dlBytes); err != nil {
		t.Fatal(err)
	}

	// Verify k-0000 appears ONCE at rev2 ("updated"), k-0001 does NOT appear, and MinVisible works across segments.
	st := leader.Stats()
	if st.SealedSegments != 1 || st.FreezingLive != 0 || st.Live != 120 {
		t.Fatalf("unexpected segmented stats: %+v", st)
	}
	hits, err := leader.Search(Search{Vector: batch1[0].Vector, K: 10, MinVisible: &Token{ID: "k-0000", Revision: 2}})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	foundUpdated := false
	for _, h := range hits {
		if seen[h.ID] {
			t.Fatalf("duplicate ID %s across Growing+Sealed", h.ID)
		}
		seen[h.ID] = true
		if h.ID == "k-0001" {
			t.Fatal("deleted record k-0001 leaked from Sealed segment")
		}
		if h.ID == "k-0000" {
			if h.Revision != 2 || h.Payload["t"] != "updated" {
				t.Fatalf("stale revision returned for k-0000: %+v", h)
			}
			foundUpdated = true
		}
	}
	if !foundUpdated {
		t.Fatal("updated record k-0000@rev2 missing from search")
	}

	// Verify MinVisible for a record living inside the Sealed segment (k-0050@rev1) succeeds,
	// and a future revision returns ErrNotVisible.
	if _, err := follower.Search(Search{Vector: batch1[50].Vector, K: 5, MinVisible: &Token{ID: "k-0050", Revision: 1}}); err != nil {
		t.Fatalf("MinVisible on sealed record failed: %v", err)
	}
	if _, err := follower.Search(Search{Vector: batch1[50].Vector, K: 5, MinVisible: &Token{ID: "k-0050", Revision: 99}}); err != ErrNotVisible {
		t.Fatalf("expected ErrNotVisible, got %v", err)
	}

	// 3. Incremental SegmentedCheckpoint export -> restore without re-uploading sealed segment!
	cp, err := leader.ExportCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	if len(cp.Sealed) != 1 || cp.Sealed[0].Manifest.Key != manifest.Key || len(cp.Sealed[0].DeletedIDs) != 2 {
		t.Fatalf("unexpected segmented checkpoint: %+v", cp.Sealed)
	}
	restored, err := RestoreSegmentedIndex(ctx, cp, policy, nil, func(ctx context.Context, m Manifest) ([]byte, error) {
		p := filepath.Join(t.TempDir(), "restore.vseg")
		if err := objects.DownloadSegmentToFile(ctx, m, p); err != nil {
			return nil, err
		}
		return os.ReadFile(p)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if restored.Stats() != leader.Stats() {
		t.Fatalf("restored stats mismatch: got %+v want %+v", restored.Stats(), leader.Stats())
	}
	rHits, err := restored.Search(Search{Vector: batch1[0].Vector, K: 10, Exact: true})
	if err != nil {
		t.Fatal(err)
	}
	lHits, err := leader.Search(Search{Vector: batch1[0].Vector, K: 10, Exact: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(rHits) != len(lHits) || rHits[0].ID != lHits[0].ID || rHits[0].Revision != lHits[0].Revision {
		t.Fatalf("restored exact search mismatch: got %+v want %+v", rHits[0], lHits[0])
	}
}

func TestStep4CLSMCompactionAndSegmentCacheGC(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewSource(888))
	const dim = 16
	makeVec := func() []float64 {
		v := make([]float64, dim)
		for d := range v {
			v[d] = rng.NormFloat64()
		}
		return v
	}

	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 8
	policy := SegmentPolicy{
		MaxGrowingNodes:   50,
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
	exact := NewIndex(dim)

	// Create 5 sealed segments (60 records each = 300 total).
	all := make([]Record, 0, 300)
	for segNum := 0; segNum < 5; segNum++ {
		batch := make([]Record, 60)
		for i := 0; i < 60; i++ {
			id := fmt.Sprintf("c-%04d", segNum*60+i)
			batch[i] = Record{ID: id, Revision: 1, Vector: makeVec(), Payload: map[string]string{"s": fmt.Sprint(segNum)}}
		}
		if err := si.Apply(batch); err != nil {
			t.Fatal(err)
		}
		_ = exact.Apply(batch)
		all = append(all, batch...)
		if _, _, err := si.SealNow(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// Delete 70% of segment 0 records so it triggers low-live-ratio compaction too.
	var dels []Record
	for i := 0; i < 42; i++ {
		dels = append(dels, Record{ID: fmt.Sprintf("c-%04d", i), Revision: 2, Deleted: true})
	}
	if err := si.Apply(dels); err != nil {
		t.Fatal(err)
	}
	_ = exact.Apply(dels)

	if !si.NeedsCompaction() {
		t.Fatal("expected NeedsCompaction() == true with 5 sealed segments > MaxSealedSegments(3)")
	}

	// Run concurrent searches while CompactNow runs to verify race freedom.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = si.Search(Search{Vector: all[100].Vector, K: 10})
			}
		}
	}()

	plan, _, err := si.CompactNow(ctx)
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.DropSegmentIDs) < 3 {
		t.Fatalf("expected >=3 segments compacted, got %v", plan.DropSegmentIDs)
	}
	st := si.Stats()
	if st.SealedSegments > policy.MaxSealedSegments {
		t.Fatalf("expected sealed segments <= %d after compaction, got %d", policy.MaxSealedSegments, st.SealedSegments)
	}
	if st.Live != 300-42 {
		t.Fatalf("expected %d live records after compaction, got %d", 300-42, st.Live)
	}
	if st.SealedTotal != st.SealedLive {
		t.Fatalf("expected compacted segments to physically drop all tombstones: total=%d live=%d", st.SealedTotal, st.SealedLive)
	}

	// Verify exact search parity after compaction.
	want, _ := exact.Search(Search{Vector: all[150].Vector, K: 10, Exact: true})
	got, err := si.Search(Search{Vector: all[150].Vector, K: 10, Exact: true})
	if err != nil || len(got) != len(want) {
		t.Fatalf("exact search mismatch after compaction: got=%d want=%d err=%v", len(got), len(want), err)
	}
	for j := range want {
		if got[j].ID != want[j].ID {
			t.Fatalf("hit %d mismatch: got %s want %s", j, got[j].ID, want[j].ID)
		}
	}

	// Closing index must release every mmap segment and leave 0 cached files on disk.
	if err := si.Close(); err != nil {
		t.Fatal(err)
	}
	if cache.CachedFiles() != 0 {
		t.Fatalf("leaked %d cached segment files after Close()", cache.CachedFiles())
	}
}

func TestStep4DDataCheckpointWALTruncationAndReceiptTTL(t *testing.T) {
	ctx := context.Background()
	route := &ClusterRouting{Version: 1, Centers: [][]float64{{-10, 0}, {10, 0}}}
	repo, db := newFakeRepo()
	repo.routing = route
	repo.packed = &packedStore{count: 1}

	// Write 10 WAL batches (5 entries each = 50 LSNs) directly into packed WAL stream.
	walMem := &dataWALMemory{
		latest: map[string]Record{},
		state:  mutationBatchState{routing: route, records: map[string]uint64{}, lastCluster: map[string]IndexPartitionID{}, receipts: map[string]receipt{}},
	}
	nowMS := time.Now().UnixMilli()
	for bNum := uint64(1); bNum <= 10; bNum++ {
		batch := mutationLogBatch{
			Number:  bNum,
			WALOnly: true,
			First:   (bNum-1)*5 + 1,
		}
		for j := 0; j < 5; j++ {
			seq := batch.First + uint64(j)
			vec := []float64{-10, 0}
			if seq%2 == 0 {
				vec = []float64{10, 0}
			}
			id := fmt.Sprintf("rec-%02d", seq)
			rec := Record{ID: id, Revision: 1, Vector: vec}
			batch.Entries = append(batch.Entries, mutationLogEntry{
				RequestID: fmt.Sprintf("req-%02d", seq),
				Digest:    "d",
				Record:    rec,
			})
			walMem.state.records[id] = 1
			walMem.state.end = seq
			walMem.state.number = bNum
			walMem.state.receipts[fmt.Sprintf("req-%02d", seq)] = receipt{Digest: "d", Record: rec, CreatedMS: nowMS - int64(30*time.Hour/time.Millisecond)}
		}
		walMem.apply(batch)
		raw, err := json.Marshal(batch)
		if err != nil {
			t.Fatal(err)
		}
		tx, _ := repo.begin()
		_ = tx.Set(dataWAL(repo.Prefix).Key(bNum), raw)
		_ = tx.Set([]byte(repo.Prefix+"log-head"), []byte(fmt.Sprint(batch.last())))
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Save compact vector-free DataCheckpoint at LSN 50.
	cp := walMem.SnapshotDataCheckpoint(route, nowMS)
	if cp.CheckpointLSN != 50 || len(cp.Records) != 50 {
		t.Fatalf("unexpected DataCheckpoint: lsn=%d records=%d", cp.CheckpointLSN, len(cp.Records))
	}
	if cp.Records["rec-01"].LastCluster != "index-0000" || cp.Records["rec-02"].LastCluster != "index-0001" {
		t.Fatalf("missing LastCluster in DataCheckpoint: %+v %+v", cp.Records["rec-01"], cp.Records["rec-02"])
	}
	if err := repo.SaveDataCheckpoint(ctx, cp); err != nil {
		t.Fatal(err)
	}

	// 2. TruncateDataWAL with safeLSN = 30 (batches 1..6 = LSNs 1..30 must be deleted; batches 7..10 kept!).
	rep, err := repo.TruncateDataWAL(ctx, 30, 512)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DeletedBatches != 6 || rep.NewFloor != 30 {
		t.Fatalf("unexpected truncation report: %+v", rep)
	}
	// Verify batches 1..6 are physically gone from KV and batches 7..10 remain.
	tx, _ := repo.begin()
	for bNum := uint64(1); bNum <= 10; bNum++ {
		_, gErr := tx.Get(ctx, dataWAL(repo.Prefix).Key(bNum))
		if bNum <= 6 && gErr == nil {
			t.Fatalf("WAL batch %d should have been physically deleted", bNum)
		}
		if bNum > 6 && gErr != nil {
			t.Fatalf("WAL batch %d above safeLSN should have been retained: %v", bNum, gErr)
		}
	}
	_ = tx.Rollback()

	// 3. Simulate Data Owner recovery via loadDataMemory: revisions & lastCluster for truncated
	// records (rec-01..rec-30) must still be accurately restored from DataCheckpoint!
	_ = db
	state := &appendLease{owner: Ownership{Offset: 50}}
	if err := repo.loadDataMemory(ctx, state); err != nil {
		t.Fatal(err)
	}
	if state.wal.state.records["rec-01"] != 1 || state.wal.state.lastCluster["rec-01"] != "index-0000" || state.wal.state.lastCluster["rec-02"] != "index-0001" {
		t.Fatalf("loadDataMemory failed to seed from DataCheckpoint: rev=%d c1=%q c2=%q",
			state.wal.state.records["rec-01"], state.wal.state.lastCluster["rec-01"], state.wal.state.lastCluster["rec-02"])
	}

	// 4. Test in-memory PruneReceipts + hourly-bucketed KV GCExpiredReceiptBuckets.
	prunedMem := walMem.state.PruneReceipts(nowMS, 24*time.Hour)
	if prunedMem != 50 || len(walMem.state.receipts) != 0 {
		t.Fatalf("expected 50 expired in-memory receipts pruned, got %d (left=%d)", prunedMem, len(walMem.state.receipts))
	}
	tx, _ = repo.begin()
	oldTime := nowMS - int64(48*time.Hour/time.Millisecond)
	_ = WriteTTLReceipt(tx, repo.Prefix, "req-old-1", receipt{Digest: "a", Record: Record{ID: "x", Revision: 1}}, oldTime)
	_ = WriteTTLReceipt(tx, repo.Prefix, "req-old-2", receipt{Digest: "b", Record: Record{ID: "y", Revision: 1}}, oldTime)
	_ = WriteTTLReceipt(tx, repo.Prefix, "req-fresh", receipt{Digest: "c", Record: Record{ID: "z", Revision: 1}}, nowMS)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	deletedKV, err := repo.GCExpiredReceiptBuckets(ctx, nowMS, 24*time.Hour, 128)
	if err != nil {
		t.Fatal(err)
	}
	if deletedKV != 2 {
		t.Fatalf("expected 2 expired receipt keys deleted, got %d", deletedKV)
	}
	tx, _ = repo.begin()
	if _, err := tx.Get(ctx, receiptTTLKey(repo.Prefix, receiptTTLBucket(nowMS), "req-fresh")); err != nil {
		t.Fatalf("fresh receipt was wrongly deleted: %v", err)
	}
	_ = tx.Rollback()
}

func BenchmarkStep4SealedMmapLoadAndSearch(b *testing.B) {
	records := dataset(10000, 128)
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 64
	cfg.Quantization = QuantSQ8
	raw, err := BuildSealedSegmentBytes(1, 128, cfg, records)
	if err != nil {
		b.Fatal(err)
	}
	path := filepath.Join(b.TempDir(), "bench.vseg")
	if err := WriteSealedSegmentFile(path, raw); err != nil {
		b.Fatal(err)
	}

	b.Run("mmap-open-10k-128d-sq8", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			seg, err := OpenSealedSegment(path, cfg)
			if err != nil {
				b.Fatal(err)
			}
			_ = seg.Close()
		}
	})

	seg, err := OpenSealedSegment(path, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer seg.Close()

	qUnf := Search{Vector: records[100].Vector, K: 10}
	b.Run("mmap-search-unfiltered-sq8", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _, _ = seg.Search(qUnf, cfg.ExactThreshold)
		}
	})
	qFilt := Search{Vector: records[3].Vector, K: 10, Filter: map[string]string{"group": "3"}}
	b.Run("mmap-search-filtered-10pct-sq8", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _, _ = seg.Search(qFilt, cfg.ExactThreshold)
		}
	})
}
