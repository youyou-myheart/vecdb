package vector

import (
	"context"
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
