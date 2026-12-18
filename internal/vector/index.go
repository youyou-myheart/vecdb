package vector

import (
	"container/heap"
	"errors"
	"math"
	"sort"
	"strings"
	"sync"
)

var ErrNotVisible = errors.New("visibility token not reached")

const (
	MetricL2     = "l2"
	MetricIP     = "ip"
	MetricCosine = "cosine"

	QuantNone = ""
	QuantF64  = "f64"
	QuantF32  = "f32"
	QuantSQ8  = "sq8"
	QuantBQ   = "bq"
)

func normalizeMetric(m string) string {
	if m == "" {
		return MetricL2
	}
	return m
}

func validMetric(m string) bool {
	return m == "" || m == MetricL2 || m == MetricIP || m == MetricCosine
}

func validQuantization(q string) bool {
	return q == QuantNone || q == QuantF64 || q == QuantF32 || q == QuantSQ8 || q == QuantBQ
}

func isCompactQuantization(q string) bool {
	return q == QuantF32 || q == QuantSQ8 || q == QuantBQ
}

func metricDistance(metric string, a, b []float64) float64 {
	switch metric {
	case MetricIP:
		var dot float64
		for j, x := range a {
			dot += x * b[j]
		}
		return 1.0 - dot
	case MetricCosine:
		var dot, na, nb float64
		for j, x := range a {
			y := b[j]
			dot += x * y
			na += x * x
			nb += y * y
		}
		if na == 0 || nb == 0 {
			return 1.0
		}
		return 1.0 - dot/(math.Sqrt(na)*math.Sqrt(nb))
	default:
		return l2(a, b)
	}
}

var float32BufPool = sync.Pool{
	New: func() any {
		b := make([]float32, 0, 128)
		return &b
	},
}

func acquireQueryFloat32(metric string, q Search) ([]float32, func()) {
	if len(q.VectorF32) > 0 {
		if metric != MetricCosine {
			return q.VectorF32, func() {}
		}
		bp := float32BufPool.Get().(*[]float32)
		buf := *bp
		if cap(buf) < len(q.VectorF32) {
			buf = make([]float32, len(q.VectorF32))
		} else {
			buf = buf[:len(q.VectorF32)]
		}
		var norm float64
		for _, x := range q.VectorF32 {
			fx := float64(x)
			norm += fx * fx
		}
		if norm > 0 {
			inv := float32(1.0 / math.Sqrt(norm))
			for j, x := range q.VectorF32 {
				buf[j] = x * inv
			}
		} else {
			copy(buf, q.VectorF32)
		}
		*bp = buf
		return buf, func() { float32BufPool.Put(bp) }
	}
	bp := float32BufPool.Get().(*[]float32)
	buf := *bp
	if cap(buf) < len(q.Vector) {
		buf = make([]float32, len(q.Vector))
	} else {
		buf = buf[:len(q.Vector)]
	}
	if metric == MetricCosine {
		var norm float64
		for _, x := range q.Vector {
			norm += x * x
		}
		if norm > 0 {
			inv := 1.0 / math.Sqrt(norm)
			for j, x := range q.Vector {
				buf[j] = float32(x * inv)
			}
			*bp = buf
			return buf, func() { float32BufPool.Put(bp) }
		}
	}
	for j, x := range q.Vector {
		buf[j] = float32(x)
	}
	*bp = buf
	return buf, func() { float32BufPool.Put(bp) }
}

func graphFloat32Vector(metric string, v []float64) []float32 {
	out := make([]float32, len(v))
	if metric == MetricCosine {
		var norm float64
		for _, x := range v {
			norm += x * x
		}
		if norm > 0 {
			inv := 1.0 / math.Sqrt(norm)
			for j, x := range v {
				out[j] = float32(x * inv)
			}
			return out
		}
	}
	for j, x := range v {
		out[j] = float32(x)
	}
	return out
}

func ValidateVector(v []float64, dimension int) error {
	if len(v) != dimension {
		return errors.New("vector dimension mismatch")
	}
	for _, x := range v {
		if math.IsNaN(x) || math.IsInf(x, 0) || math.Abs(x) > 1e15 {
			return errors.New("vector values must be finite and within +/-1e15")
		}
	}
	return nil
}

func ValidateVectorF32(v []float32, dimension int) error {
	if len(v) != dimension {
		return errors.New("vector dimension mismatch")
	}
	for _, x := range v {
		fx := float64(x)
		if math.IsNaN(fx) || math.IsInf(fx, 0) || math.Abs(fx) > 1e15 {
			return errors.New("vector values must be finite and within +/-1e15")
		}
	}
	return nil
}

type Token struct {
	ID       string `json:"id"`
	Revision uint64 `json:"revision"`
}
type Search struct {
	visibilityIndex IndexPartitionID
	visibilityAll   bool
	IndexPartitions []IndexPartitionID `json:"index_partitions,omitempty"`
	Exact           bool               `json:"exact,omitempty"`
	EFSearch        int                `json:"ef_search,omitempty"`
	NProbe          int                `json:"n_probe,omitempty"`
	Vector          []float64          `json:"vector,omitempty"`
	VectorF32       []float32          `json:"vector_f32,omitempty"`
	K               int                `json:"k"`
	Filter          map[string]string  `json:"filter"`
	FilterClauses   []FilterClause     `json:"filter_clauses,omitempty"`
	QueryText       string             `json:"query_text,omitempty"`
	TextFields      []string           `json:"text_fields,omitempty"`
	HybridAlpha     float64            `json:"hybrid_alpha,omitempty"`
	RRFK            int                `json:"rrf_k,omitempty"`
	MinVisible      *Token             `json:"min_visible,omitempty"`
}
type Hit struct {
	ID       string            `json:"id"`
	Revision uint64            `json:"revision"`
	Distance float64           `json:"distance"`
	Payload  map[string]string `json:"payload"`
}

// ExactIndex is a correctness baseline, not ANN. A single lock publishes complete batches.
type ExactIndex struct {
	mu        sync.RWMutex
	records   map[string]Record
	dimension int
	metric    string
}

func NewIndex(d int) *ExactIndex { return &ExactIndex{records: map[string]Record{}, dimension: d} }
func NewExactIndexWithMetric(d int, metric string) (*ExactIndex, error) {
	if !validMetric(metric) {
		return nil, errors.New("unsupported distance metric")
	}
	return &ExactIndex{records: map[string]Record{}, dimension: d, metric: metric}, nil
}
func (i *ExactIndex) Apply(batch []Record) error {
	if err := validateBatch(batch, i.dimension); err != nil {
		return err
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, r := range batch {
		if r.Revision > i.records[r.ID].Revision {
			i.records[r.ID] = cloneRecord(r)
		}
	}
	return nil
}
func (i *ExactIndex) Snapshot() []Record {
	i.mu.RLock()
	defer i.mu.RUnlock()
	out := make([]Record, 0, len(i.records))
	for _, r := range i.records {
		out = append(out, cloneRecord(r))
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}
func (i *ExactIndex) Search(q Search) ([]Hit, error) {
	if e := validateQuery(q, i.dimension); e != nil {
		return nil, e
	}
	i.mu.RLock()
	defer i.mu.RUnlock()
	if q.MinVisible != nil {
		if i.records[q.MinVisible.ID].Revision < q.MinVisible.Revision {
			return nil, ErrNotVisible
		}
	}
	hasVec := len(q.Vector) > 0 || len(q.VectorF32) > 0
	qVec := q.Vector
	if len(qVec) == 0 && len(q.VectorF32) > 0 {
		qVec = make([]float64, len(q.VectorF32))
		for j, x := range q.VectorF32 {
			qVec[j] = float64(x)
		}
	}
	var dense []Hit
	if hasVec {
		candK := q.K
		if strings.TrimSpace(q.QueryText) != "" {
			candK = min(max(q.K*4, 50), 1000)
		}
		best := make(topK, 0, candK)
		for _, r := range i.records {
			if r.Deleted || !matchesAllFilters(r, q.Filter, q.FilterClauses) {
				continue
			}
			best.offer(candidate{r.ID, r.Revision, metricDistance(i.metric, qVec, r.Vector)}, candK)
		}
		dense = materialize(best, i.records)
	}
	if strings.TrimSpace(q.QueryText) != "" {
		bm := newBM25Index()
		allowed := make(map[string]struct{})
		for _, r := range i.records {
			if r.Deleted || !matchesAllFilters(r, q.Filter, q.FilterClauses) {
				continue
			}
			bm.add(r)
			allowed[r.ID] = struct{}{}
		}
		candK := q.K
		if hasVec {
			candK = min(max(q.K*4, 50), 1000)
		}
		lex := bm.search(q.QueryText, q.TextFields, allowed, candK)
		if !hasVec {
			return fuseHybridRRF(nil, lex, i.records, 0, q.RRFK, q.K), nil
		}
		return fuseHybridRRF(dense, lex, i.records, q.HybridAlpha, q.RRFK, q.K), nil
	}
	return dense, nil
}

// Callers must not be able to mutate an active query view via shared maps/slices.
func cloneRecord(r Record) Record {
	r.Vector = append([]float64(nil), r.Vector...)
	if r.Payload != nil {
		p := make(map[string]string, len(r.Payload))
		for k, v := range r.Payload {
			p[k] = v
		}
		r.Payload = p
	}
	return r
}

type candidate struct {
	id       string
	revision uint64
	distance float64
}

func better(a, b candidate) bool {
	if a.distance == b.distance {
		return a.id < b.id
	}
	return a.distance < b.distance
}

type topK []candidate

func (h topK) Len() int           { return len(h) }
func (h topK) Less(i, j int) bool { return better(h[j], h[i]) }
func (h topK) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *topK) Push(x any)        { *h = append(*h, x.(candidate)) }
func (h *topK) Pop() any          { a := *h; x := a[len(a)-1]; *h = a[:len(a)-1]; return x }
func (h *topK) offer(c candidate, k int) {
	if len(*h) < k {
		heap.Push(h, c)
	} else if better(c, (*h)[0]) {
		(*h)[0] = c
		heap.Fix(h, 0)
	}
}
func l2(a, b []float64) float64 {
	var d float64
	for j, x := range a {
		v := x - b[j]
		d += v * v
	}
	return d
}
func matches(r Record, f map[string]string) bool {
	for k, v := range f {
		actual, ok := r.Payload[k]
		if !ok || actual != v {
			return false
		}
	}
	return true
}
func clonePayload(p map[string]string) map[string]string {
	if p == nil {
		return nil
	}
	out := make(map[string]string, len(p))
	for k, v := range p {
		out[k] = v
	}
	return out
}
func materialize(h topK, records map[string]Record) []Hit {
	sort.Slice(h, func(a, b int) bool { return better(h[a], h[b]) })
	out := make([]Hit, len(h))
	for j, c := range h {
		out[j] = Hit{c.id, c.revision, c.distance, clonePayload(records[c.id].Payload)}
	}
	return out
}
func validateBatch(batch []Record, d int) error {
	for _, r := range batch {
		if r.ID == "" || r.Revision == 0 {
			return errors.New("invalid record identity/version")
		}
		if !r.Deleted {
			if err := ValidateVector(r.Vector, d); err != nil {
				return err
			}
		}
	}
	return nil
}
func validateQuery(q Search, d int) error {
	hasVec := len(q.VectorF32) > 0 || len(q.Vector) > 0
	hasText := strings.TrimSpace(q.QueryText) != ""
	if hasVec {
		if len(q.VectorF32) > 0 {
			if err := ValidateVectorF32(q.VectorF32, d); err != nil {
				return err
			}
		} else {
			if err := ValidateVector(q.Vector, d); err != nil {
				return err
			}
		}
	} else if !hasText {
		if err := ValidateVector(q.Vector, d); err != nil {
			return err
		}
	}
	if q.K < 1 || q.K > 1000 {
		return errors.New("k must be between 1 and 1000")
	}
	if q.NProbe < 0 || q.NProbe > MaxDynamicShards {
		return errors.New("n_probe must be between 0 and 4096")
	}
	if err := validateFilterClauses(q.FilterClauses); err != nil {
		return err
	}
	if err := validateHybridParams(q); err != nil {
		return err
	}
	if q.MinVisible != nil && (q.MinVisible.ID == "" || q.MinVisible.Revision == 0) {
		return errors.New("invalid visibility token")
	}
	return nil
}
