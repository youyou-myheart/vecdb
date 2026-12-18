package vector

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"testing"
)

func TestFilterClausesRichOperators(t *testing.T) {
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 2 // force HNSW path when matching > 2
	cfg.Metric = MetricCosine
	idx, err := NewHNSWIndex(4, cfg)
	if err != nil {
		t.Fatalf("NewHNSWIndex: %v", err)
	}

	docs := []Record{
		{ID: "d1", Revision: 1, Vector: []float64{1, 0, 0, 0}, Payload: map[string]string{"category": "rag", "price": "19.5", "created_at": "2026-01-10T00:00:00Z", "title": "Distributed Vector Engine"}},
		{ID: "d2", Revision: 1, Vector: []float64{0.9, 0.1, 0, 0}, Payload: map[string]string{"category": "rag", "price": "49.0", "created_at": "2026-03-15T00:00:00Z", "title": "FStore Blob Storage Guide"}},
		{ID: "d3", Revision: 1, Vector: []float64{0.8, 0.2, 0, 0}, Payload: map[string]string{"category": "ops", "price": "99.9", "created_at": "2026-06-20T00:00:00Z", "title": "Kubernetes Production Runbook"}},
		{ID: "d4", Revision: 1, Vector: []float64{0.7, 0.3, 0, 0}, Payload: map[string]string{"category": "ml", "price": "120.0", "created_at": "2026-08-01T00:00:00Z", "title": "Binary Quantization Paper"}},
		{ID: "d5", Revision: 1, Vector: []float64{0.6, 0.4, 0, 0}, Payload: map[string]string{"category": "rag", "price": "5.0", "created_at": "2025-12-01T00:00:00Z", "title": "Legacy Vector Index"}},
	}
	if err := idx.Apply(docs); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	// Numeric range: 10 <= price < 100
	hits, err := idx.Search(Search{
		Vector: []float64{1, 0, 0, 0},
		K:      10,
		FilterClauses: []FilterClause{
			{Field: "price", Op: FilterOpGte, Value: "10"},
			{Field: "price", Op: FilterOpLt, Value: "100"},
		},
	})
	if err != nil {
		t.Fatalf("numeric range search: %v", err)
	}
	if len(hits) != 3 || hits[0].ID != "d1" || hits[1].ID != "d2" || hits[2].ID != "d3" {
		t.Fatalf("expected [d1 d2 d3], got %+v", hits)
	}

	// ISO timestamp + IN + contains + ne
	hits, err = idx.Search(Search{
		Vector: []float64{1, 0, 0, 0},
		K:      10,
		FilterClauses: []FilterClause{
			{Field: "category", Op: FilterOpIn, Values: []string{"rag", "ops"}},
			{Field: "created_at", Op: FilterOpGte, Value: "2026-01-01T00:00:00Z"},
			{Field: "title", Op: FilterOpContains, Value: "storage"},
			{Field: "category", Op: FilterOpNe, Value: "ml"},
		},
	})
	if err != nil {
		t.Fatalf("combined filter search: %v", err)
	}
	if len(hits) != 1 || hits[0].ID != "d2" {
		t.Fatalf("expected [d2], got %+v", hits)
	}

	// Prefix + legacy equality filter combined
	hits, err = idx.Search(Search{
		Vector: []float64{1, 0, 0, 0},
		K:      10,
		Filter: map[string]string{"category": "rag"},
		FilterClauses: []FilterClause{
			{Field: "title", Op: FilterOpPrefix, Value: "Distributed"},
		},
	})
	if err != nil {
		t.Fatalf("prefix search: %v", err)
	}
	if len(hits) != 1 || hits[0].ID != "d1" {
		t.Fatalf("expected [d1], got %+v", hits)
	}

	// Invalid operator rejected
	if _, err := idx.Search(Search{
		Vector:        []float64{1, 0, 0, 0},
		K:             5,
		FilterClauses: []FilterClause{{Field: "price", Op: "regex", Value: ".*"}},
	}); err == nil {
		t.Fatal("expected error for unsupported filter op")
	}
}

func TestHybridBM25AndRRFFusion(t *testing.T) {
	cfg := DefaultIndexConfig()
	cfg.Metric = MetricCosine
	idx, err := NewHNSWIndex(4, cfg)
	if err != nil {
		t.Fatalf("NewHNSWIndex: %v", err)
	}

	// doc-dense: closest vector, unrelated text
	// doc-hybrid: close vector AND exact keyword match
	// doc-lexical: distant vector, exact keyword match
	// doc-cn: Chinese CJK text
	docs := []Record{
		{ID: "doc-dense", Revision: 1, Vector: []float64{1.0, 0.0, 0.0, 0.0}, Payload: map[string]string{"title": "gardening tips", "body": "watering tomatoes in spring"}},
		{ID: "doc-hybrid", Revision: 1, Vector: []float64{0.96, 0.28, 0.0, 0.0}, Payload: map[string]string{"title": "fstore raft failover", "body": "fstore raft leader election recovery rpo zero"}},
		{ID: "doc-lexical", Revision: 1, Vector: []float64{0.0, 0.0, 1.0, 0.0}, Payload: map[string]string{"title": "fstore raft notes", "body": "fstore raft quorum maintenance"}},
		{ID: "doc-cn", Revision: 1, Vector: []float64{0.0, 1.0, 0.0, 0.0}, Payload: map[string]string{"title": "向量数据库运维指南", "body": "混合检索与二值量化实战"}},
	}
	if err := idx.Apply(docs); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	// 1) Pure BM25 English search (no vector required)
	lexHits, stats, err := idx.SearchWithStats(Search{
		QueryText: "fstore raft recovery",
		K:         3,
	})
	if err != nil {
		t.Fatalf("pure BM25 search: %v", err)
	}
	if stats.Plan != "bm25" {
		t.Fatalf("expected plan bm25, got %q", stats.Plan)
	}
	if len(lexHits) < 2 || lexHits[0].ID != "doc-hybrid" {
		t.Fatalf("expected doc-hybrid top BM25 hit, got %+v", lexHits)
	}

	// 2) Pure BM25 Chinese CJK search with TextFields restriction
	cnHits, err := idx.Search(Search{
		QueryText:  "二值量化",
		TextFields: []string{"body"},
		K:          2,
	})
	if err != nil {
		t.Fatalf("CJK BM25 search: %v", err)
	}
	if len(cnHits) != 1 || cnHits[0].ID != "doc-cn" {
		t.Fatalf("expected [doc-cn], got %+v", cnHits)
	}

	// 3) Hybrid Vector + BM25 RRF fusion: doc-hybrid ranks #1 even though doc-dense has slightly closer vector
	hybHits, hStats, err := idx.SearchWithStats(Search{
		Vector:      []float64{1.0, 0.0, 0.0, 0.0},
		QueryText:   "fstore raft leader recovery",
		HybridAlpha: 0.5,
		RRFK:        60,
		K:           3,
	})
	if err != nil {
		t.Fatalf("hybrid RRF search: %v", err)
	}
	if hStats.Plan != "hybrid-rrf" {
		t.Fatalf("expected plan hybrid-rrf, got %q", hStats.Plan)
	}
	if len(hybHits) == 0 || hybHits[0].ID != "doc-hybrid" {
		t.Fatalf("expected doc-hybrid ranked #1 in hybrid RRF, got %+v", hybHits)
	}
}

func TestBinaryQuantization768DMemoryAndRecall(t *testing.T) {
	const dim = 768
	const n = 400
	const k = 10

	if got := QuantBQBytesPerVector(dim); got != 96 {
		t.Fatalf("expected 96 bytes for 768d BQ (32x smaller than 3072B float32), got %d", got)
	}
	if ratio := (dim * 4) / QuantBQBytesPerVector(dim); ratio != 32 {
		t.Fatalf("expected 32x compression vs float32, got %dx", ratio)
	}

	rng := rand.New(rand.NewSource(2026))
	randUnit := func() []float64 {
		v := make([]float64, dim)
		var norm float64
		for j := 0; j < dim; j++ {
			x := rng.NormFloat64()
			v[j] = x
			norm += x * x
		}
		inv := 1.0 / math.Sqrt(norm)
		for j := range v {
			v[j] *= inv
		}
		return v
	}

	exactIdx, err := NewExactIndexWithMetric(dim, MetricCosine)
	if err != nil {
		t.Fatalf("NewExactIndexWithMetric: %v", err)
	}
	bqCfg := IndexConfig{
		M:              16,
		EFConstruction: 128,
		EFSearch:       128,
		ExactThreshold: 16,
		MaxCandidates:  1024,
		Metric:         MetricCosine,
		Quantization:   QuantBQ,
	}
	bqIdx, err := NewHNSWIndex(dim, bqCfg)
	if err != nil {
		t.Fatalf("NewHNSWIndex(BQ): %v", err)
	}

	// Create clustered vectors so nearest neighbors are well-separated in 768d.
	centers := make([][]float64, 20)
	for c := range centers {
		centers[c] = randUnit()
	}
	recs := make([]Record, n)
	for i := 0; i < n; i++ {
		c := centers[i%len(centers)]
		v := make([]float64, dim)
		var norm float64
		for j := 0; j < dim; j++ {
			x := c[j] + 0.15*rng.NormFloat64()
			v[j] = x
			norm += x * x
		}
		inv := 1.0 / math.Sqrt(norm)
		for j := range v {
			v[j] *= inv
		}
		recs[i] = Record{
			ID:       "v-" + string(rune('a'+i/26)) + string(rune('a'+i%26)) + "-" + string(rune('0'+i%10)),
			Revision: 1,
			Vector:   v,
			Payload:  map[string]string{"cluster": string(rune('a' + i%len(centers)))},
		}
	}
	if err := exactIdx.Apply(recs); err != nil {
		t.Fatalf("exact Apply: %v", err)
	}
	if err := bqIdx.Apply(recs); err != nil {
		t.Fatalf("bq Apply: %v", err)
	}

	// Verify Recall@10 over 20 queries.
	var recallSum float64
	for qIdx := 0; qIdx < 20; qIdx++ {
		qv := centers[qIdx]
		gt, err := exactIdx.Search(Search{Vector: qv, K: k})
		if err != nil {
			t.Fatalf("exact Search: %v", err)
		}
		got, err := bqIdx.Search(Search{Vector: qv, K: k})
		if err != nil {
			t.Fatalf("bq Search: %v", err)
		}
		gtSet := make(map[string]struct{}, len(gt))
		for _, h := range gt {
			gtSet[h.ID] = struct{}{}
		}
		matched := 0
		for _, h := range got {
			if _, ok := gtSet[h.ID]; ok {
				matched++
			}
		}
		recallSum += float64(matched) / float64(k)
	}
	avgRecall := recallSum / 20.0
	if avgRecall < 0.90 {
		t.Fatalf("expected 768d BQ+rerank Recall@10 >= 0.90, got %.4f", avgRecall)
	}

	// Verify SealedSegment mmap roundtrip with QuantBQ + FilterClauses.
	segPath := filepath.Join(t.TempDir(), "bq-768d.seg")
	segBytes, err := BuildSealedSegmentBytes(1, dim, bqCfg, recs[:50])
	if err != nil {
		t.Fatalf("BuildSealedSegmentBytes(BQ): %v", err)
	}
	if err := WriteSealedSegmentFile(segPath, segBytes); err != nil {
		t.Fatalf("WriteSealedSegmentFile(BQ): %v", err)
	}
	seg, err := OpenSealedSegment(segPath, bqCfg)
	if err != nil {
		t.Fatalf("OpenSealedSegment(BQ): %v", err)
	}
	defer seg.Close()
	segHits, _, err := seg.Search(Search{
		Vector: centers[0],
		K:      5,
		FilterClauses: []FilterClause{
			{Field: "cluster", Op: FilterOpIn, Values: []string{"a", "b"}},
		},
	}, 16)
	if err != nil {
		t.Fatalf("SealedSegment.Search(BQ+FilterClauses): %v", err)
	}
	if len(segHits) == 0 {
		t.Fatal("expected hits from BQ sealed segment")
	}
	for _, h := range segHits {
		if h.Payload["cluster"] != "a" && h.Payload["cluster"] != "b" {
			t.Fatalf("unexpected cluster in filtered BQ segment hit: %+v", h)
		}
	}

	// Verify Rebuild preserves BQ + BM25 cleanly.
	if err := bqIdx.Rebuild(context.Background()); err != nil {
		t.Fatalf("Rebuild(BQ): %v", err)
	}
	if _, err := bqIdx.Search(Search{Vector: centers[0], K: 5}); err != nil {
		t.Fatalf("post-rebuild BQ search: %v", err)
	}
}

func TestMultiPartitionHybridBM25AndFilterClauses(t *testing.T) {
	ctx := context.Background()
	root, _ := newFakeRepo()
	root.Dimension = 4
	p, err := OpenPartitionedService(ctx, root, partitionObjects(), 3)
	if err != nil {
		t.Fatalf("OpenPartitionedService: %v", err)
	}
	items := []BatchMutationItem{
		{ID: "mp-1", Mutation: Mutation{RequestID: "r1", Vector: []float64{1, 0, 0, 0}, Payload: map[string]string{"tier": "gold", "score": "90", "body": "gardening flowers"}}},
		{ID: "mp-2", Mutation: Mutation{RequestID: "r2", Vector: []float64{0.92, 0.39, 0, 0}, Payload: map[string]string{"tier": "gold", "score": "85", "body": "fstore raft snapshot recovery"}}},
		{ID: "mp-3", Mutation: Mutation{RequestID: "r3", Vector: []float64{0, 1, 0, 0}, Payload: map[string]string{"tier": "silver", "score": "40", "body": "fstore raft guide"}}},
		{ID: "mp-4", Mutation: Mutation{RequestID: "r4", Vector: []float64{0, 0, 1, 0}, Payload: map[string]string{"tier": "bronze", "body": "no score field"}}},
	}
	for _, r := range p.MutateBatch(ctx, items) {
		if r.Err != nil {
			t.Fatalf("MutateBatch: %v", r.Err)
		}
	}
	if err := p.Sync(ctx); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Cross-partition hybrid RRF + eq/gt/lte clauses
	hits, err := p.SearchContext(ctx, Search{
		Vector:      []float64{1, 0, 0, 0},
		QueryText:   "fstore raft snapshot",
		HybridAlpha: 0.5,
		RRFK:        60,
		K:           3,
		FilterClauses: []FilterClause{
			{Field: "tier", Op: FilterOpEq, Value: "gold"},
			{Field: "score", Op: FilterOpGt, Value: "80"},
			{Field: "score", Op: FilterOpLte, Value: "95"},
		},
	})
	if err != nil {
		t.Fatalf("multi-partition hybrid search: %v", err)
	}
	if len(hits) != 2 || hits[0].ID != "mp-2" {
		t.Fatalf("expected mp-2 top hit across partitions, got %+v", hits)
	}

	// Validation edge cases: empty field, empty 'in', invalid hybrid_alpha, invalid rrf_k
	for _, bad := range []Search{
		{Vector: []float64{1, 0, 0, 0}, K: 2, FilterClauses: []FilterClause{{Field: "", Op: FilterOpEq, Value: "x"}}},
		{Vector: []float64{1, 0, 0, 0}, K: 2, FilterClauses: []FilterClause{{Field: "tier", Op: FilterOpIn}}},
		{Vector: []float64{1, 0, 0, 0}, QueryText: "raft", HybridAlpha: 1.5, K: 2},
		{Vector: []float64{1, 0, 0, 0}, QueryText: "raft", RRFK: -1, K: 2},
	} {
		if _, err := p.SearchContext(ctx, bad); err == nil {
			t.Fatalf("expected validation error for %+v", bad)
		}
	}
}

func TestBM25UpdateDeleteAndGrowingFlatBQDeltaRollback(t *testing.T) {
	// 1) GrowingFlat + QuantBQ + BM25 update/delete lifecycle
	cfg := DefaultIndexConfig()
	cfg.Metric = MetricCosine
	cfg.Quantization = QuantBQ
	cfg.ExactThreshold = 2
	idx, err := NewHNSWIndex(4, cfg)
	if err != nil {
		t.Fatalf("NewHNSWIndex: %v", err)
	}
	idx.EnableGrowingFlat(4)
	defer idx.StopGrowingSeal()

	if err := idx.Apply([]Record{
		{ID: "g1", Revision: 1, Vector: []float64{1, 0, 0, 0}, Payload: map[string]string{"text": "alpha beta"}},
		{ID: "g2", Revision: 1, Vector: []float64{0, 1, 0, 0}, Payload: map[string]string{"text": "gamma delta"}},
	}); err != nil {
		t.Fatalf("Apply growing: %v", err)
	}
	// Update g1 text to remove "alpha" and add "omega"; delete g2.
	if err := idx.Apply([]Record{
		{ID: "g1", Revision: 2, Vector: []float64{1, 0, 0, 0}, Payload: map[string]string{"text": "omega beta"}},
		{ID: "g2", Revision: 2, Deleted: true},
	}); err != nil {
		t.Fatalf("Apply update/delete: %v", err)
	}
	if err := idx.FlushGrowing(); err != nil {
		t.Fatalf("FlushGrowing: %v", err)
	}
	if hits, err := idx.Search(Search{QueryText: "alpha", K: 5}); err != nil || len(hits) != 0 {
		t.Fatalf("stale term 'alpha' should not match after update: %+v, err=%v", hits, err)
	}
	if hits, err := idx.Search(Search{QueryText: "gamma", K: 5}); err != nil || len(hits) != 0 {
		t.Fatalf("deleted doc 'gamma' should not match: %+v, err=%v", hits, err)
	}
	if hits, err := idx.Search(Search{QueryText: "omega", K: 5}); err != nil || len(hits) != 1 || hits[0].ID != "g1" {
		t.Fatalf("expected updated term 'omega' to match g1, got %+v, err=%v", hits, err)
	}

	// 2) GraphDelta GenerateDelta / PrepareDelta / ApplyDelta (forward & reverse rollback) with BQ + BM25
	dIdx, err := NewHNSWIndex(4, cfg)
	if err != nil {
		t.Fatalf("NewHNSWIndex delta: %v", err)
	}
	if err := dIdx.Apply([]Record{
		{ID: "b1", Revision: 1, Vector: []float64{1, 0, 0, 0}, Payload: map[string]string{"text": "initial term"}},
	}); err != nil {
		t.Fatalf("seed Apply: %v", err)
	}
	delta, err := dIdx.GenerateDelta([]Record{
		{ID: "b1", Revision: 2, Vector: []float64{0, 1, 0, 0}, Payload: map[string]string{"text": "mutated term"}},
		{ID: "b2", Revision: 1, Vector: []float64{0, 0, 1, 0}, Payload: map[string]string{"text": "brandnew keyword"}},
	})
	if err != nil {
		t.Fatalf("GenerateDelta: %v", err)
	}
	if err := dIdx.PrepareDelta(delta); err != nil {
		t.Fatalf("PrepareDelta: %v", err)
	}
	// After PrepareDelta (which applies & rolls back), brandnew keyword must NOT exist.
	if hits, err := dIdx.Search(Search{QueryText: "brandnew", K: 5}); err != nil || len(hits) != 0 {
		t.Fatalf("expected rolled-back PrepareDelta not to expose 'brandnew': %+v, err=%v", hits, err)
	}
	// Apply forward -> brandnew visible; apply reverse -> rolled back cleanly.
	if err := dIdx.ApplyDelta(delta, false); err != nil {
		t.Fatalf("ApplyDelta forward: %v", err)
	}
	if hits, err := dIdx.Search(Search{QueryText: "brandnew", K: 5}); err != nil || len(hits) != 1 || hits[0].ID != "b2" {
		t.Fatalf("expected 'brandnew' after forward ApplyDelta: %+v, err=%v", hits, err)
	}
	if err := dIdx.ApplyDelta(delta, true); err != nil {
		t.Fatalf("ApplyDelta reverse: %v", err)
	}
	if hits, err := dIdx.Search(Search{QueryText: "initial", K: 5}); err != nil || len(hits) != 1 || hits[0].ID != "b1" {
		t.Fatalf("expected 'initial' restored after reverse ApplyDelta: %+v, err=%v", hits, err)
	}

	// Cover quantizeBQFloat64 + L2 BQ distance directly
	bv1 := quantizeBQFloat64([]float64{1, -1, 1, -1})
	bv2 := quantizeBQFloat64([]float64{1, 1, 1, -1})
	if d := bqDistance(MetricL2, bv1, bv2); math.Abs(d-0.25) > 1e-9 {
		t.Fatalf("expected normalized Hamming distance 0.25, got %v", d)
	}
}

func TestDynamicShardedIndexNProbeAndPureBM25AfterSplit(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultIndexConfig()
	cfg.Metric = MetricCosine
	cfg.Quantization = QuantF32
	cfg.ExactThreshold = 8
	segPol := DefaultSegmentPolicy()
	topoPol := DefaultSplitMergePolicy()
	topoPol.DefaultNProbe = 1

	dyn, err := NewDynamicShardedIndex(4, cfg, segPol, topoPol, nil, nil, nil, "nprobe-test/")
	if err != nil {
		t.Fatalf("NewDynamicShardedIndex: %v", err)
	}
	defer dyn.Close()

	// Insert two well-separated clusters into 1 initial shard, then split 1 -> 2.
	var recs []Record
	for i := 0; i < 40; i++ {
		if i%2 == 0 {
			recs = append(recs, Record{
				ID:       fmt.Sprintf("left-%02d", i),
				Revision: 1,
				Vector:   []float64{1.0, 0.02 * float64(i%5), 0, 0},
				Payload:  map[string]string{"text": "fstore raft storage"},
			})
		} else {
			recs = append(recs, Record{
				ID:       fmt.Sprintf("right-%02d", i),
				Revision: 1,
				Vector:   []float64{0, 0, 1.0, 0.02 * float64(i%5)},
				Payload:  map[string]string{"text": "kubernetes helm chart"},
			})
		}
	}
	if err := dyn.Apply(recs); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := dyn.SplitShard(ctx, "index-0000"); err != nil {
		t.Fatalf("SplitShard: %v", err)
	}

	// DefaultNProbe=1 hits single-shard fast path and returns left cluster hits.
	hits, _, err := dyn.Search(Search{Vector: []float64{1, 0, 0, 0}, K: 5})
	if err != nil || len(hits) != 5 {
		t.Fatalf("NProbe=1 search failed: hits=%d err=%v", len(hits), err)
	}
	for _, h := range hits {
		if h.Payload["text"] != "fstore raft storage" {
			t.Fatalf("unexpected cross-cluster hit on NProbe=1: %+v", h)
		}
	}

	// Pure BM25 (no vector) still scans all split shards cleanly.
	bmHits, _, err := dyn.Search(Search{QueryText: "kubernetes helm", K: 5})
	if err != nil || len(bmHits) == 0 {
		t.Fatalf("pure BM25 across split shards failed: hits=%d err=%v", len(bmHits), err)
	}

	// Invalid NProbe rejected.
	if _, _, err := dyn.Search(Search{Vector: []float64{1, 0, 0, 0}, K: 5, NProbe: -1}); err == nil {
		t.Fatal("expected error for negative n_probe")
	}
}

func BenchmarkTrack2Quantization768D(b *testing.B) {
	const dim = 768
	const n = 2000
	rng := rand.New(rand.NewSource(768))
	randUnit := func() []float64 {
		v := make([]float64, dim)
		var norm float64
		for j := 0; j < dim; j++ {
			x := rng.NormFloat64()
			v[j] = x
			norm += x * x
		}
		inv := 1.0 / math.Sqrt(norm)
		for j := range v {
			v[j] *= inv
		}
		return v
	}
	centers := make([][]float64, 40)
	for c := range centers {
		centers[c] = randUnit()
	}
	recs := make([]Record, n)
	for i := 0; i < n; i++ {
		c := centers[i%len(centers)]
		v := make([]float64, dim)
		var norm float64
		for j := 0; j < dim; j++ {
			x := c[j] + 0.15*rng.NormFloat64()
			v[j] = x
			norm += x * x
		}
		inv := 1.0 / math.Sqrt(norm)
		for j := range v {
			v[j] *= inv
		}
		recs[i] = Record{
			ID:       fmt.Sprintf("v-%05d", i),
			Revision: 1,
			Vector:   v,
			Payload:  map[string]string{"cluster": fmt.Sprintf("c%02d", i%len(centers))},
		}
	}

	exactIdx, err := NewExactIndexWithMetric(dim, MetricCosine)
	if err != nil {
		b.Fatal(err)
	}
	if err := exactIdx.Apply(recs); err != nil {
		b.Fatal(err)
	}
	gt := make([]map[string]struct{}, len(centers))
	for qi, qv := range centers {
		hits, err := exactIdx.Search(Search{Vector: qv, K: 10})
		if err != nil {
			b.Fatal(err)
		}
		set := make(map[string]struct{}, len(hits))
		for _, h := range hits {
			set[h.ID] = struct{}{}
		}
		gt[qi] = set
	}

	for _, quant := range []string{QuantF32, QuantSQ8, QuantBQ} {
		b.Run("quant="+quant, func(b *testing.B) {
			cfg := IndexConfig{
				M: 16, EFConstruction: 128, EFSearch: 64,
				ExactThreshold: 64, MaxCandidates: 1024,
				Metric: MetricCosine, Quantization: quant,
			}
			idx, err := NewHNSWIndex(dim, cfg)
			if err != nil {
				b.Fatal(err)
			}
			if err := idx.Apply(recs); err != nil {
				b.Fatal(err)
			}
			// Measure Recall@10 over all 40 cluster queries
			var matched int
			for qi, qv := range centers {
				hits, err := idx.Search(Search{Vector: qv, K: 10})
				if err != nil {
					b.Fatal(err)
				}
				for _, h := range hits {
					if _, ok := gt[qi][h.ID]; ok {
						matched++
					}
				}
			}
			recall := float64(matched) / float64(len(centers)*10)
			b.ReportMetric(recall, "recall@10")

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				qi := 0
				for pb.Next() {
					qv := centers[qi%len(centers)]
					qi++
					if _, err := idx.Search(Search{Vector: qv, K: 10}); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

func BenchmarkTrack2HybridAndRichFilters(b *testing.B) {
	const dim = 128
	const n = 5000
	rng := rand.New(rand.NewSource(128))
	topics := []string{"fstore raft failover recovery", "kubernetes helm deployment runbook", "binary quantization memory reduction", "distributed hnsw vector index", "multi tenant rbac audit log"}
	cats := []string{"rag", "ops", "ml", "infra", "sec"}

	cfg := IndexConfig{
		M: 16, EFConstruction: 128, EFSearch: 64,
		ExactThreshold: 64, MaxCandidates: 1024,
		Metric: MetricCosine, Quantization: QuantF32,
	}
	idx, err := NewHNSWIndex(dim, cfg)
	if err != nil {
		b.Fatal(err)
	}
	recs := make([]Record, n)
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		var norm float64
		for j := 0; j < dim; j++ {
			x := rng.NormFloat64()
			v[j] = x
			norm += x * x
		}
		inv := 1.0 / math.Sqrt(norm)
		for j := range v {
			v[j] *= inv
		}
		recs[i] = Record{
			ID:       fmt.Sprintf("doc-%05d", i),
			Revision: 1,
			Vector:   v,
			Payload: map[string]string{
				"category": cats[i%len(cats)],
				"price":    fmt.Sprintf("%d", (i%100)+1),
				"body":     fmt.Sprintf("%s section %d", topics[i%len(topics)], i%50),
			},
		}
	}
	if err := idx.Apply(recs); err != nil {
		b.Fatal(err)
	}
	qv := recs[0].Vector
	// Warm lazy BM25 index once before measuring steady-state queries
	if _, err := idx.Search(Search{QueryText: "fstore raft recovery", K: 10}); err != nil {
		b.Fatal(err)
	}

	b.Run("DenseANN_128d", func(b *testing.B) {
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := idx.Search(Search{Vector: qv, K: 10}); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})

	b.Run("RichFilterClauses_RangeAndIn", func(b *testing.B) {
		q := Search{
			Vector: qv,
			K:      10,
			FilterClauses: []FilterClause{
				{Field: "category", Op: FilterOpIn, Values: []string{"rag", "ops"}},
				{Field: "price", Op: FilterOpGte, Value: "10"},
				{Field: "price", Op: FilterOpLte, Value: "30"},
			},
		}
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := idx.Search(q); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})

	b.Run("PureBM25_5kDocs", func(b *testing.B) {
		q := Search{QueryText: "fstore raft failover recovery", K: 10}
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := idx.Search(q); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})

	b.Run("HybridRRF_VectorPlusBM25", func(b *testing.B) {
		q := Search{Vector: qv, QueryText: "fstore raft failover recovery", HybridAlpha: 0.5, RRFK: 60, K: 10}
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := idx.Search(q); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}
