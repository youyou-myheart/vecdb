package vector

import (
	"context"
	"errors"
	"log"
	"math"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"example.com/vector-storage/internal/ann"
)

type IndexConfig struct {
	M              int    `json:"m"`
	EFConstruction int    `json:"ef_construction"`
	EFSearch       int    `json:"ef_search"`
	ExactThreshold int    `json:"exact_threshold"`
	MaxCandidates  int    `json:"max_candidates"`
	Metric         string `json:"metric,omitempty"`
	Quantization   string `json:"quantization,omitempty"`
}

func DefaultIndexConfig() IndexConfig {
	return IndexConfig{M: 16, EFConstruction: 200, EFSearch: 256, ExactThreshold: 128, MaxCandidates: 4096}
}
func (c IndexConfig) validate() error {
	if c.M < 2 || c.M > 64 || c.EFConstruction < c.M || c.EFConstruction > 4096 || c.EFSearch < 1 || c.EFSearch > 4096 || c.ExactThreshold < 0 || c.MaxCandidates < 1 || c.MaxCandidates > 100000 {
		return errors.New("invalid HNSW configuration")
	}
	if !validMetric(c.Metric) {
		return errors.New("unsupported HNSW metric")
	}
	if !validQuantization(c.Quantization) {
		return errors.New("unsupported HNSW quantization")
	}
	return nil
}
func float32Vector(v []float64) []float32 {
	out := make([]float32, len(v))
	for j, x := range v {
		out[j] = float32(x)
	}
	return out
}

type nodeVersion struct {
	ID       string `json:"id"`
	Revision uint64 `json:"revision"`
}
type HNSWIndex struct {
	// Local query strategy; config is also persisted in graph snapshots and deltas.
	exactThreshold       int
	poison               error
	rebuildMu            sync.Mutex
	rebuildDelta         map[string]Record
	mu                   sync.RWMutex
	graph                *ann.Graph
	records              map[string]Record
	nodes                map[uint64]nodeVersion
	recordLabel          map[string]uint64
	liveBits             []uint64
	sq8                  map[string]quantizedVec
	bq                   map[string]bqVec
	postings             payloadIndex
	bm25Mu               sync.RWMutex
	bm25                 *bm25Index
	dimension            int
	config               IndexConfig
	next                 uint64
	epoch                uint64
	lastReplacementEpoch uint64 // Protected by mu; data updates only advance epoch.
	live                 int
	growingFlat          bool
	sealBatchSize        int
	growing              map[string]growingEntry
	sealCh               chan struct{}
	sealStop             chan struct{}
	sealWG               sync.WaitGroup
}

func NewHNSWIndex(d int, c IndexConfig) (*HNSWIndex, error) {
	if d < 1 || d > 4096 {
		return nil, errors.New("invalid dimension")
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	graph, err := ann.NewWithMetric(d, c.M, c.EFConstruction, c.Metric)
	if err != nil {
		return nil, err
	}
	var sq map[string]quantizedVec
	if c.Quantization == QuantSQ8 {
		sq = map[string]quantizedVec{}
	}
	var bq map[string]bqVec
	if c.Quantization == QuantBQ {
		bq = map[string]bqVec{}
	}
	return &HNSWIndex{
		graph:          graph,
		records:        map[string]Record{},
		nodes:          map[uint64]nodeVersion{},
		recordLabel:    map[string]uint64{},
		sq8:            sq,
		bq:             bq,
		postings:       payloadIndex{},
		dimension:      d,
		config:         c,
		exactThreshold: c.ExactThreshold,
	}, nil
}

func (i *HNSWIndex) storeRecord(r Record) Record {
	c := cloneRecord(r)
	if isCompactQuantization(i.config.Quantization) {
		c.Vector = nil
	}
	return c
}

func (i *HNSWIndex) setLiveLabelLocked(id string, label uint64) {
	if old, ok := i.recordLabel[id]; ok {
		if w := int(old >> 6); w < len(i.liveBits) {
			i.liveBits[w] &^= 1 << (old & 63)
		}
	}
	word := int(label >> 6)
	if word >= len(i.liveBits) {
		grow := max(word+1, len(i.liveBits)*2)
		next := make([]uint64, grow)
		copy(next, i.liveBits)
		i.liveBits = next
	}
	i.liveBits[word] |= 1 << (label & 63)
	i.recordLabel[id] = label
}

func (i *HNSWIndex) clearLiveLabelLocked(id string) {
	if old, ok := i.recordLabel[id]; ok {
		if w := int(old >> 6); w < len(i.liveBits) {
			i.liveBits[w] &^= 1 << (old & 63)
		}
		delete(i.recordLabel, id)
	}
}

func (i *HNSWIndex) rebuildAuxIndexesLocked() error {
	i.recordLabel = make(map[string]uint64, i.live)
	if i.next > 0 {
		i.liveBits = make([]uint64, int(i.next>>6)+1)
	} else {
		i.liveBits = nil
	}
	if i.config.Quantization == QuantSQ8 {
		i.sq8 = make(map[string]quantizedVec, i.live)
	} else {
		i.sq8 = nil
	}
	if i.config.Quantization == QuantBQ {
		i.bq = make(map[string]bqVec, i.live)
	} else {
		i.bq = nil
	}
	if i.bm25 != nil {
		i.bm25 = newBM25Index()
		for _, r := range i.records {
			if !r.Deleted {
				i.bm25.add(r)
			}
		}
	}
	for label, meta := range i.nodes {
		r, ok := i.records[meta.ID]
		if !ok || r.Deleted || r.Revision != meta.Revision {
			continue
		}
		i.setLiveLabelLocked(r.ID, label)
		if i.config.Quantization == QuantSQ8 || i.config.Quantization == QuantBQ {
			var v32 []float32
			if len(r.Vector) > 0 {
				v32 = graphFloat32Vector(i.config.Metric, r.Vector)
			} else {
				var err error
				v32, err = i.graph.Vector(label)
				if err != nil {
					return err
				}
			}
			if i.config.Quantization == QuantSQ8 {
				i.sq8[r.ID] = quantizeSQ8Float32(v32)
			} else {
				i.bq[r.ID] = quantizeBQFloat32(v32)
			}
		}
	}
	return nil
}

func (i *HNSWIndex) recordVectorLocked(id string) ([]float64, error) {
	if g, ok := i.growing[id]; ok && len(g.record.Vector) > 0 {
		return g.record.Vector, nil
	}
	r := i.records[id]
	if len(r.Vector) > 0 {
		return r.Vector, nil
	}
	label, ok := i.recordLabel[id]
	if !ok {
		return nil, errors.New("missing live label for record")
	}
	v32, err := i.graph.Vector(label)
	if err != nil {
		return nil, err
	}
	out := make([]float64, len(v32))
	for j, x := range v32 {
		out[j] = float64(x)
	}
	return out, nil
}

func (i *HNSWIndex) materializeRecordLocked(r Record) (Record, error) {
	c := cloneRecord(r)
	if !c.Deleted && len(c.Vector) == 0 {
		v, err := i.recordVectorLocked(c.ID)
		if err != nil {
			return Record{}, err
		}
		c.Vector = v
	}
	return c, nil
}

func (i *HNSWIndex) snapshotRecordsLocked() ([]Record, error) {
	out := make([]Record, 0, len(i.records))
	for _, r := range i.records {
		m, err := i.materializeRecordLocked(r)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out, nil
}

func (i *HNSWIndex) scoreLocked(qVec []float64, qF32 []float32, r Record, label uint64) float64 {
	if g, ok := i.growing[r.ID]; ok {
		return f32Distance(i.config.Metric, qF32, g.vec32)
	}
	switch i.config.Quantization {
	case QuantSQ8:
		if qv, ok := i.sq8[r.ID]; ok {
			return sq8Distance(i.config.Metric, qF32, qv)
		}
	case QuantBQ:
		if bv, ok := i.bq[r.ID]; ok {
			return bqDistance(i.config.Metric, quantizeBQFloat32(qF32), bv)
		}
	case QuantF32:
		if label == 0 {
			label = i.recordLabel[r.ID]
		}
		if label != 0 {
			if v32, err := i.graph.Vector(label); err == nil {
				return f32Distance(i.config.Metric, qF32, v32)
			}
		}
	}
	return metricDistance(i.config.Metric, qVec, r.Vector)
}

func (i *HNSWIndex) rerankBQLocked(qF32 []float32, cands topK, k int) topK {
	if len(cands) == 0 {
		return cands
	}
	reranked := make(topK, 0, min(len(cands), k))
	for _, c := range cands {
		if g, ok := i.growing[c.id]; ok {
			reranked.offer(candidate{c.id, c.revision, f32Distance(i.config.Metric, qF32, g.vec32)}, k)
			continue
		}
		if label, ok := i.recordLabel[c.id]; ok && label != 0 {
			if v32, err := i.graph.Vector(label); err == nil {
				reranked.offer(candidate{c.id, c.revision, f32Distance(i.config.Metric, qF32, v32)}, k)
				continue
			}
		}
		reranked.offer(c, k)
	}
	return reranked
}

func (i *HNSWIndex) Apply(batch []Record) error {
	if err := validateBatch(batch, i.dimension); err != nil {
		return err
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.growingFlat {
		return i.applyGrowingLocked(batch)
	}
	return i.applyLocked(batch, true)
}
func (i *HNSWIndex) applyLocked(batch []Record, reuseLabels bool) error {
	if i.poison != nil {
		return i.poison
	}
	// Coalesce a replay batch: only its highest new version needs a graph node.
	latest := map[string]Record{}
	for _, r := range batch {
		if r.Revision > i.records[r.ID].Revision && r.Revision > latest[r.ID].Revision {
			latest[r.ID] = r
		}
	}
	if uint64(len(latest)) > ^uint64(0)-i.next {
		return errors.New("node IDs exhausted")
	}
	ids := make([]string, 0, len(latest))
	for id := range latest {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		r := latest[id]
		old := i.records[id]
		// An unchanged vector has the same graph edges. Advance its visible
		// version and refresh postings below. Compact indexes omit old.Vector,
		// so they cannot prove equality and take the normal insertion path.
		label := i.recordLabel[id]
		if reuseLabels && !r.Deleted && !old.Deleted && label != 0 &&
			slices.EqualFunc(old.Vector, r.Vector, func(a, b float64) bool { return math.Float64bits(a) == math.Float64bits(b) }) {
			i.nodes[label] = nodeVersion{id, r.Revision}
		} else if !r.Deleted {
			v32 := graphFloat32Vector(i.config.Metric, r.Vector)
			i.next++
			if err := i.graph.Add(i.next, v32); err != nil {
				return err
			}
			i.nodes[i.next] = nodeVersion{r.ID, r.Revision}
			i.setLiveLabelLocked(id, i.next)
			if i.config.Quantization == QuantSQ8 {
				i.sq8[id] = quantizeSQ8Float32(v32)
			} else if i.config.Quantization == QuantBQ {
				i.bq[id] = quantizeBQFloat32(v32)
			}
		} else {
			i.clearLiveLabelLocked(id)
			if i.sq8 != nil {
				delete(i.sq8, id)
			}
			if i.bq != nil {
				delete(i.bq, id)
			}
		}
		i.postings.remove(old)
		if i.bm25 != nil {
			i.bm25.remove(id)
		}
		if old.Revision != 0 && !old.Deleted {
			i.live--
		}
		if !r.Deleted {
			i.live++
		}
		i.postings.add(r)
		if i.bm25 != nil {
			i.bm25.add(r)
		}
		i.records[id] = i.storeRecord(r)
		if i.rebuildDelta != nil {
			i.rebuildDelta[id] = cloneRecord(r)
		}
		i.epoch++
	}
	return nil
}
func (i *HNSWIndex) Snapshot() []Record {
	i.mu.RLock()
	defer i.mu.RUnlock()
	out, err := i.snapshotRecordsLocked()
	if err != nil {
		return snapshotRecords(i.records)
	}
	return out
}
func snapshotRecords(records map[string]Record) []Record {
	out := make([]Record, 0, len(records))
	for _, r := range records {
		out = append(out, cloneRecord(r))
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}

type QueryStats struct {
	Plan                 string `json:"plan"`
	DistanceComputations int    `json:"distance_computations"`
	Candidates           int    `json:"candidates"`
	Fallback             bool   `json:"fallback"`
}

func (i *HNSWIndex) Search(q Search) ([]Hit, error) {
	hits, _, err := i.SearchWithStats(q)
	return hits, err
}
func (i *HNSWIndex) SearchWithStats(q Search) ([]Hit, QueryStats, error) {
	if err := validateQuery(q, i.dimension); err != nil {
		return nil, QueryStats{}, err
	}
	if q.EFSearch < 0 || q.EFSearch > 4096 {
		return nil, QueryStats{}, errors.New("ef_search must be 0..4096")
	}
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.searchWithStatsLocked(q, true)
}

func (i *HNSWIndex) searchBM25RLocked(queryText string, fields []string, allowed map[string]struct{}, k int) []bm25Hit {
	i.bm25Mu.RLock()
	bm := i.bm25
	if bm != nil {
		hits := bm.search(queryText, fields, allowed, k)
		i.bm25Mu.RUnlock()
		return hits
	}
	i.bm25Mu.RUnlock()

	i.bm25Mu.Lock()
	if i.bm25 == nil {
		built := newBM25Index()
		for _, r := range i.records {
			if !r.Deleted {
				built.add(r)
			}
		}
		i.bm25 = built
	}
	bm = i.bm25
	i.bm25Mu.Unlock()

	i.bm25Mu.RLock()
	hits := bm.search(queryText, fields, allowed, k)
	i.bm25Mu.RUnlock()
	return hits
}

func (i *HNSWIndex) searchWithStatsLocked(q Search, returnExactHits bool) ([]Hit, QueryStats, error) {
	stats := QueryStats{}
	if i.poison != nil {
		return nil, stats, i.poison
	}
	if q.MinVisible != nil && i.records[q.MinVisible.ID].Revision < q.MinVisible.Revision {
		return nil, stats, ErrNotVisible
	}
	allowed := i.postings.selectIDs(q.Filter)
	if len(q.FilterClauses) > 0 {
		filtered := make(map[string]struct{})
		if allowed != nil {
			for id := range allowed {
				r := i.records[id]
				if !r.Deleted && matchFilterClauses(r.Payload, q.FilterClauses) {
					filtered[id] = struct{}{}
				}
			}
		} else {
			for id, r := range i.records {
				if !r.Deleted && matchFilterClauses(r.Payload, q.FilterClauses) {
					filtered[id] = struct{}{}
				}
			}
		}
		allowed = filtered
	}
	matching := i.live
	if allowed != nil {
		matching = len(allowed)
	}
	hasVec := len(q.Vector) > 0 || len(q.VectorF32) > 0
	if strings.TrimSpace(q.QueryText) != "" {
		if matching == 0 {
			stats.Plan = "bm25"
			return []Hit{}, stats, nil
		}
		if !hasVec {
			stats.Plan = "bm25"
			lex := i.searchBM25RLocked(q.QueryText, q.TextFields, allowed, q.K)
			return fuseHybridRRF(nil, lex, i.records, 0, q.RRFK, q.K), stats, nil
		}
		candK := min(max(q.K*4, 50), 1000)
		denseQ := q
		denseQ.QueryText = ""
		denseQ.K = candK
		denseHits, denseStats, err := i.searchWithStatsLocked(denseQ, returnExactHits)
		if err != nil {
			return nil, denseStats, err
		}
		lex := i.searchBM25RLocked(q.QueryText, q.TextFields, allowed, candK)
		denseStats.Plan = "hybrid-rrf"
		return fuseHybridRRF(denseHits, lex, i.records, q.HybridAlpha, q.RRFK, q.K), denseStats, nil
	}
	query, releaseQuery := acquireQueryFloat32(i.config.Metric, q)
	defer releaseQuery()
	var qBQ bqVec
	if i.config.Quantization == QuantBQ {
		qBQ = quantizeBQFloat32(query)
	}
	qVec := q.Vector
	if i.config.Quantization != QuantF32 && i.config.Quantization != QuantSQ8 && i.config.Quantization != QuantBQ && len(qVec) == 0 && len(q.VectorF32) > 0 {
		qVec = make([]float64, len(q.VectorF32))
		for j, x := range q.VectorF32 {
			qVec[j] = float64(x)
		}
	}
	exact := func() []Hit {
		if !returnExactHits {
			return nil
		}
		if matching == 0 {
			return []Hit{}
		}
		if i.config.Quantization == QuantF32 {
			needK := min(q.K, matching)
			idsBuf, distsBuf, releaseScratch := acquireSearchScratch(needK)
			defer releaseScratch()
			var n, comps int
			var err error
			if allowed != nil {
				var stackLbls [64]uint64
				lbls := stackLbls[:0]
				if len(allowed) > len(stackLbls) {
					lbls = make([]uint64, 0, len(allowed))
				}
				for id := range allowed {
					if lbl, ok := i.recordLabel[id]; ok {
						lbls = append(lbls, lbl)
					}
				}
				n, comps, err = i.graph.ExactSearchLabelsInto(query, lbls, needK, idsBuf, distsBuf)
			} else if len(i.liveBits) > 0 {
				n, comps, err = i.graph.ExactSearchBitsetInto(query, i.liveBits, needK, idsBuf, distsBuf)
			}
			if err == nil {
				stats.DistanceComputations += comps
				best := make(topK, 0, n)
				for idx := 0; idx < n; idx++ {
					meta := i.nodes[idsBuf[idx]]
					best.offer(candidate{meta.ID, meta.Revision, float64(distsBuf[idx])}, q.K)
				}
				if len(i.growing) > 0 {
					stats.DistanceComputations += i.searchGrowingLocked(query, allowed, q.K, &best)
				}
				return materialize(best, i.records)
			}
		}
		candK := q.K
		if i.config.Quantization == QuantBQ {
			candK = min(max(q.K*4, 32), matching)
		}
		best := make(topK, 0, candK)
		score := func(r Record) {
			if r.Deleted {
				return
			}
			stats.DistanceComputations++
			var dist float64
			if i.config.Quantization == QuantBQ {
				if bv, ok := i.bq[r.ID]; ok {
					dist = bqDistance(i.config.Metric, qBQ, bv)
				} else {
					dist = i.scoreLocked(qVec, query, r, 0)
				}
			} else {
				dist = i.scoreLocked(qVec, query, r, 0)
			}
			best.offer(candidate{r.ID, r.Revision, dist}, candK)
		}
		if allowed != nil {
			for id := range allowed {
				score(i.records[id])
			}
		} else {
			for _, r := range i.records {
				score(r)
			}
		}
		if i.config.Quantization == QuantBQ {
			best = i.rerankBQLocked(query, best, q.K)
		}
		return materialize(best, i.records)
	}
	if q.Exact || matching <= i.exactThreshold || matching <= q.K {
		stats.Plan = "exact"
		return exact(), stats, nil
	}
	sealedLive := i.live - len(i.growing)
	if sealedLive <= 0 || len(i.nodes) == 0 {
		stats.Plan = "growing-flat"
		best := make(topK, 0, q.K)
		stats.DistanceComputations += i.searchGrowingLocked(query, allowed, q.K, &best)
		return materialize(best, i.records), stats, nil
	}
	stats.Plan = "hnsw"
	ef := i.config.EFSearch
	if q.EFSearch != 0 {
		ef = q.EFSearch
	}
	var allowBits []uint64
	if allowed != nil {
		filterBits, releaseBits := acquireBitsetScratch(len(i.liveBits))
		defer releaseBits()
		for id := range allowed {
			if label, ok := i.recordLabel[id]; ok {
				filterBits[label>>6] |= 1 << (label & 63)
			}
		}
		allowBits = filterBits
	} else if len(i.nodes) > sealedLive {
		allowBits = i.liveBits
	}
	searchEF := ef
	if allowBits != nil {
		// hnswlib's filtered searchBaseLayerST stops only once top_candidates.size() == ef
		// (or the entire graph is visited), so keep searchEF strictly below matching.
		maxReachable := max(q.K, matching-1)
		if q.EFSearch != 0 {
			searchEF = min(ef, maxReachable)
		} else if allowed != nil {
			searchEF = min(ef, min(maxReachable, max(q.K*4, matching/4)))
		} else {
			searchEF = min(ef, maxReachable)
		}
	}
	limit := min(i.config.MaxCandidates, len(i.nodes))
	budget := min(limit, max(q.K*4, searchEF))
	if i.config.Quantization == QuantF32 {
		// HNSWlib already evaluates exact float32 distances natively; only top-K
		// results need to be returned (while full searchEF still drives traversal).
		budget = min(limit, q.K)
	}
	if allowBits != nil {
		budget = min(budget, matching)
		if budget < 1 {
			budget = 1
		}
	}
	need := min(q.K, matching)
	for {
		idsBuf, distsBuf, releaseScratch := acquireSearchScratch(budget)
		n, computations, err := i.graph.SearchFilteredInto(query, budget, searchEF, allowBits, idsBuf, distsBuf)
		if err != nil {
			releaseScratch()
			return nil, stats, err
		}
		stats.DistanceComputations += computations
		stats.Candidates += n
		candK := q.K
		if i.config.Quantization == QuantBQ {
			candK = min(max(q.K*4, 32), matching)
		}
		best := make(topK, 0, candK)
		for idx := 0; idx < n; idx++ {
			node := idsBuf[idx]
			meta := i.nodes[node]
			r := i.records[meta.ID]
			if r.Deleted || r.Revision != meta.Revision {
				continue
			}
			if allowed != nil {
				if _, ok := allowed[r.ID]; !ok {
					continue
				}
			}
			var dist float64
			if i.config.Quantization == QuantF32 {
				dist = float64(distsBuf[idx])
			} else if i.config.Quantization == QuantBQ {
				stats.DistanceComputations++
				if bv, ok := i.bq[r.ID]; ok {
					dist = bqDistance(i.config.Metric, qBQ, bv)
				} else {
					dist = i.scoreLocked(qVec, query, r, node)
				}
			} else {
				stats.DistanceComputations++
				dist = i.scoreLocked(qVec, query, r, node)
			}
			best.offer(candidate{r.ID, r.Revision, dist}, candK)
		}
		releaseScratch()
		if len(i.growing) > 0 {
			stats.DistanceComputations += i.searchGrowingLocked(query, allowed, candK, &best)
		}
		if len(best) >= need {
			if i.config.Quantization == QuantBQ {
				best = i.rerankBQLocked(query, best, q.K)
			}
			return materialize(best, i.records), stats, nil
		}
		maxBudget := limit
		if allowBits != nil {
			maxBudget = min(limit, matching)
		}
		if budget >= maxBudget {
			stats.Plan = "exact-fallback"
			stats.Fallback = true
			return exact(), stats, nil
		}
		budget = min(maxBudget, budget*2)
	}
}
func (i *HNSWIndex) NeedsRebuild() bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return len(i.nodes) >= 256 && (len(i.nodes)-i.live)*10 >= len(i.nodes)*3
}

type IndexStats struct {
	Live           int `json:"live"`
	GraphNodes     int `json:"graph_nodes"`
	StaleNodes     int `json:"stale_nodes"`
	GrowingRecords int `json:"growing_records"`
}

func (i *HNSWIndex) Stats() IndexStats {
	i.mu.RLock()
	defer i.mu.RUnlock()
	sealedLive := i.live - len(i.growing)
	if sealedLive < 0 {
		sealedLive = 0
	}
	stale := len(i.nodes) - sealedLive
	if stale < 0 {
		stale = 0
	}
	return IndexStats{
		Live:           i.live,
		GraphNodes:     len(i.nodes),
		StaleNodes:     stale,
		GrowingRecords: len(i.growing),
	}
}

// Build offline, chase coalesced updates, and briefly fence writes for the final tail.
func (i *HNSWIndex) Rebuild(ctx context.Context) error {
	return i.rebuild(ctx, nil, nil)
}

// The rebuilding goroutine owns the detached input slice. Pick up newer
// versions for labels it hasn't built yet. A busy live index never has to
// yield to this step: skipped changes remain in the usual catch-up map.
func (i *HNSWIndex) foldRebuildChanges(rows []Record) int {
	if !i.mu.TryLock() {
		return 0
	}
	defer i.mu.Unlock()
	merged := 0
	for j, r := range rows {
		if next, ok := i.rebuildDelta[r.ID]; ok && next.Revision > r.Revision {
			rows[j] = next
			delete(i.rebuildDelta, r.ID)
			merged++
		}
	}
	return merged
}

// Reject quality observations superseded by a graph replacement. New data
// remains eligible and its installation epoch is returned under the index lock.
func (i *HNSWIndex) rebuild(ctx context.Context, epoch *uint64, canInstall func() bool) error {
	if !i.rebuildMu.TryLock() {
		return ErrConflict
	}
	defer i.rebuildMu.Unlock()
	started := time.Now()
	i.mu.Lock()
	if i.poison != nil {
		err := i.poison
		i.mu.Unlock()
		return err
	}
	if epoch != nil && i.lastReplacementEpoch > *epoch {
		i.mu.Unlock()
		return ErrConflict
	}
	records, err := i.snapshotRecordsLocked()
	if err != nil {
		i.mu.Unlock()
		return err
	}
	// IDs can be ordered by topic/time. A deterministic shuffle avoids building
	// long runs from one cluster and degrading cross-cluster graph connectivity.
	rand.New(rand.NewSource(42)).Shuffle(len(records), func(a, b int) { records[a], records[b] = records[b], records[a] })
	i.rebuildDelta = map[string]Record{}
	i.mu.Unlock()
	defer func() { i.mu.Lock(); i.rebuildDelta = nil; i.mu.Unlock() }()
	fresh, err := NewHNSWIndex(i.dimension, i.config)
	if err != nil {
		return err
	}
	published := false
	defer func() {
		if !published {
			fresh.graph.Close()
		}
	}()
	merged := 0
	apply := func(records []Record, fold bool) error {
		for j := range records {
			if fold && j%64 == 0 {
				merged += i.foldRebuildChanges(records[j:min(j+64, len(records))])
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fresh.Apply(records[j : j+1]); err != nil {
				return err
			}
		}
		return nil
	}
	if err = apply(records, true); err != nil {
		return err
	}
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		i.mu.Lock()
		delta := i.rebuildDelta
		i.rebuildDelta = map[string]Record{}
		if len(delta) > 256 {
			i.mu.Unlock()
			// Clone and order the detached changes outside the live lock.
			if err = apply(snapshotRecords(delta), true); err != nil {
				return err
			}
			continue
		}
		// At most 256 latest versions are applied while writes are fenced.
		if err = apply(snapshotRecords(delta), false); err != nil {
			i.mu.Unlock()
			return err
		}
		if err = ctx.Err(); err != nil {
			i.mu.Unlock()
			return err
		}
		if canInstall != nil && !canInstall() {
			i.mu.Unlock()
			return ErrFenced
		}
		i.replaceGraphLocked(fresh)
		if epoch != nil {
			*epoch = i.epoch
		}
		published = true
		i.mu.Unlock()
		if elapsed := time.Since(started); elapsed >= time.Second {
			log.Printf("HNSW rebuild completed in %v, initial records=%d, coalesced updates=%d", elapsed, len(records), merged)
		}
		return nil
	}
}
func (i *HNSWIndex) publishRebuild(expected uint64, fresh *HNSWIndex) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.epoch != expected {
		return ErrConflict
	}
	i.replaceGraphLocked(fresh)
	return nil
}
func (i *HNSWIndex) replaceGraphLocked(fresh *HNSWIndex) {
	oldGraph := i.graph
	i.graph = fresh.graph
	i.nodes = fresh.nodes
	i.recordLabel = fresh.recordLabel
	i.liveBits = fresh.liveBits
	i.sq8 = fresh.sq8
	i.bq = fresh.bq
	i.postings = fresh.postings
	i.bm25 = fresh.bm25
	i.records = fresh.records
	i.next = fresh.next
	i.live = fresh.live
	if i.growing != nil {
		clear(i.growing)
	}
	i.poison = fresh.poison
	i.epoch++
	i.lastReplacementEpoch = i.epoch
	oldGraph.Close()
}
