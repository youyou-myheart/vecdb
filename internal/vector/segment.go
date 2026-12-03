package vector

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"sync"
	"syscall"

	"example.com/vector-storage/internal/ann"
)

// SealedSegment is an immutable, zero-copy mmap-backed index segment.
// Live/deleted visibility is tracked via an in-memory bitset (1 bit per node),
// enabling O(1) cross-segment shadowing without modifying the immutable file.
type SealedSegment struct {
	mu       sync.RWMutex
	closed   bool
	path     string
	header   segmentHeader
	config   IndexConfig
	graph    *ann.Graph
	mmapData []byte

	// Indexed by label-1 (labels are contiguous 1..NodeCount).
	ids      []string
	revs     []uint64
	payloads []map[string]string
	idLabel  map[string]uint64
	postings payloadIndex
	liveBits []uint64
	live     int
}

// OpenSealedSegment verifies header CRC32 and full-file SHA-256, maps the
// segment read-only via mmap (both Go vector section and C++ HNSW graph), and
// loads compact record metadata + payload postings.
func OpenSealedSegment(path string, cfg IndexConfig) (*SealedSegment, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	size := st.Size()
	if size < segmentHeaderSize+segmentFooterSize {
		_ = f.Close()
		return nil, errors.New("truncated segment file")
	}
	mapped, err := syscall.Mmap(int(f.Fd()), 0, int(size), syscall.PROT_READ, syscall.MAP_PRIVATE)
	_ = f.Close()
	if err != nil {
		return nil, err
	}
	unmapOnErr := true
	defer func() {
		if unmapOnErr {
			_ = syscall.Munmap(mapped)
		}
	}()

	hdr, err := verifySegmentBytes(mapped)
	if err != nil {
		return nil, err
	}
	// Validate vector section length matches header metadata.
	dim := int(hdr.Dimension)
	count := int(hdr.NodeCount)
	switch hdr.Quantization {
	case QuantF64:
		if hdr.VecLength != hdr.NodeCount*uint64(dim)*8 {
			return nil, errors.New("segment f64 vector section length mismatch")
		}
	case QuantSQ8:
		if hdr.VecLength != hdr.NodeCount*uint64(8+dim) {
			return nil, errors.New("segment sq8 vector section length mismatch")
		}
	case QuantF32:
		if hdr.VecLength != 0 {
			return nil, errors.New("segment f32 vector section must be empty")
		}
	}

	graph, err := ann.OpenMmap(path, hdr.GraphOffset, hdr.GraphLength, dim, hdr.Metric)
	if err != nil {
		return nil, err
	}
	closeGraphOnErr := true
	defer func() {
		if closeGraphOnErr {
			graph.Close()
		}
	}()

	ids, revs, payloads, idLabel, postings, err := decodeSegmentMeta(mapped[hdr.MetaOffset:hdr.MetaOffset+hdr.MetaLength], count)
	if err != nil {
		return nil, err
	}

	liveBits := make([]uint64, (count>>6)+2)
	for i := 1; i <= count; i++ {
		liveBits[uint64(i)>>6] |= 1 << (uint64(i) & 63)
	}

	segCfg := cfg
	segCfg.M = int(hdr.M)
	segCfg.EFConstruction = int(hdr.EFConstruction)
	segCfg.Metric = hdr.Metric
	segCfg.Quantization = hdr.Quantization

	unmapOnErr = false
	closeGraphOnErr = false
	return &SealedSegment{
		path:     path,
		header:   hdr,
		config:   segCfg,
		graph:    graph,
		mmapData: mapped,
		ids:      ids,
		revs:     revs,
		payloads: payloads,
		idLabel:  idLabel,
		postings: postings,
		liveBits: liveBits,
		live:     count,
	}, nil
}

func decodeSegmentMeta(buf []byte, expected int) ([]string, []uint64, []map[string]string, map[string]uint64, payloadIndex, error) {
	if len(buf) < 8 {
		return nil, nil, nil, nil, nil, errors.New("truncated segment metadata")
	}
	count := int(binary.LittleEndian.Uint32(buf[0:4]))
	if count != expected {
		return nil, nil, nil, nil, nil, errors.New("segment metadata record count mismatch")
	}
	pos := 8
	ids := make([]string, count)
	revs := make([]uint64, count)
	payloads := make([]map[string]string, count)
	idLabel := make(map[string]uint64, count)
	postings := payloadIndex{}

	readU32 := func() (uint32, error) {
		if pos+4 > len(buf) {
			return 0, errors.New("truncated segment metadata u32")
		}
		v := binary.LittleEndian.Uint32(buf[pos : pos+4])
		pos += 4
		return v, nil
	}
	readStr := func() (string, error) {
		n, err := readU32()
		if err != nil {
			return "", err
		}
		if int(n) > len(buf)-pos {
			return "", errors.New("truncated segment metadata string")
		}
		s := string(buf[pos : pos+int(n)])
		pos += int(n)
		return s, nil
	}

	for i := 0; i < count; i++ {
		if pos+8 > len(buf) {
			return nil, nil, nil, nil, nil, errors.New("truncated segment revision")
		}
		rev := binary.LittleEndian.Uint64(buf[pos : pos+8])
		pos += 8
		id, err := readStr()
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		if id == "" || rev == 0 {
			return nil, nil, nil, nil, nil, errors.New("invalid segment record identity")
		}
		if _, dup := idLabel[id]; dup {
			return nil, nil, nil, nil, nil, errors.New("duplicate record id in segment")
		}
		pCount, err := readU32()
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		var pl map[string]string
		if pCount > 0 {
			pl = make(map[string]string, pCount)
			for j := uint32(0); j < pCount; j++ {
				k, err := readStr()
				if err != nil {
					return nil, nil, nil, nil, nil, err
				}
				v, err := readStr()
				if err != nil {
					return nil, nil, nil, nil, nil, err
				}
				pl[k] = v
			}
		}
		ids[i] = id
		revs[i] = rev
		payloads[i] = pl
		idLabel[id] = uint64(i + 1)
		if pl != nil {
			postings.add(Record{ID: id, Revision: rev, Payload: pl})
		}
	}
	if pos != len(buf) {
		return nil, nil, nil, nil, nil, errors.New("trailing bytes in segment metadata")
	}
	return ids, revs, payloads, idLabel, postings, nil
}

func (s *SealedSegment) ID() uint64      { return s.header.SegmentID }
func (s *SealedSegment) Path() string    { return s.path }
func (s *SealedSegment) TotalNodes() int { return int(s.header.NodeCount) }

func (s *SealedSegment) LiveNodes() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.live
}

// MaskLabel clears a shadowed or deleted record's bit in O(1) without touching
// the immutable mmap file.
func (s *SealedSegment) MaskLabel(label uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if label == 0 || label > s.header.NodeCount {
		return false
	}
	w := int(label >> 6)
	bit := uint64(1) << (label & 63)
	if s.liveBits[w]&bit == 0 {
		return false
	}
	s.liveBits[w] &^= bit
	s.live--
	idx := int(label - 1)
	if s.payloads[idx] != nil {
		s.postings.remove(Record{ID: s.ids[idx], Revision: s.revs[idx], Payload: s.payloads[idx]})
	}
	return true
}

func (s *SealedSegment) MaskID(id string) bool {
	label, ok := s.idLabel[id]
	if !ok {
		return false
	}
	return s.MaskLabel(label)
}

func (s *SealedSegment) IsLiveLabel(label uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.isLiveLabelLocked(label)
}

func (s *SealedSegment) isLiveLabelLocked(label uint64) bool {
	if label == 0 || label > s.header.NodeCount {
		return false
	}
	return (s.liveBits[label>>6] & (1 << (label & 63))) != 0
}

// LiveRecords materializes all currently live records in this segment (used by Compaction & Export).
func (s *SealedSegment) LiveRecords() ([]Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errors.New("sealed segment closed")
	}
	out := make([]Record, 0, s.live)
	for i := 0; i < len(s.ids); i++ {
		label := uint64(i + 1)
		if !s.isLiveLabelLocked(label) {
			continue
		}
		vec, err := s.vectorFloat64Locked(label)
		if err != nil {
			return nil, err
		}
		out = append(out, Record{
			ID:       s.ids[i],
			Revision: s.revs[i],
			Vector:   vec,
			Payload:  clonePayload(s.payloads[i]),
		})
	}
	return out, nil
}

func (s *SealedSegment) vectorFloat64Locked(label uint64) ([]float64, error) {
	dim := int(s.header.Dimension)
	idx := label - 1
	if s.header.Quantization == QuantF64 {
		off := s.header.VecOffset + idx*uint64(dim)*8
		out := make([]float64, dim)
		for d := 0; d < dim; d++ {
			out[d] = math.Float64frombits(binary.LittleEndian.Uint64(s.mmapData[off+uint64(d)*8:]))
		}
		return out, nil
	}
	v32, err := s.graph.Vector(label)
	if err != nil {
		return nil, err
	}
	out := make([]float64, dim)
	for d, x := range v32 {
		out[d] = float64(x)
	}
	return out, nil
}

func (s *SealedSegment) scoreLocked(qVec []float64, qF32 []float32, label uint64) float64 {
	dim := int(s.header.Dimension)
	idx := label - 1
	switch s.header.Quantization {
	case QuantSQ8:
		stride := uint64(8 + dim)
		off := s.header.VecOffset + idx*stride
		lo := math.Float32frombits(binary.LittleEndian.Uint32(s.mmapData[off : off+4]))
		scale := math.Float32frombits(binary.LittleEndian.Uint32(s.mmapData[off+4 : off+8]))
		codes := s.mmapData[off+8 : off+stride]
		return sq8Distance(s.header.Metric, qF32, quantizedVec{min: lo, scale: scale, codes: codes})
	case QuantF32:
		if v32, err := s.graph.Vector(label); err == nil {
			return f32Distance(s.header.Metric, qF32, v32)
		}
	case QuantF64:
		off := s.header.VecOffset + idx*uint64(dim)*8
		switch s.header.Metric {
		case MetricIP:
			var dot float64
			for d, x := range qVec {
				dot += x * math.Float64frombits(binary.LittleEndian.Uint64(s.mmapData[off+uint64(d)*8:]))
			}
			return 1.0 - dot
		case MetricCosine:
			var dot, na, nb float64
			for d, x := range qVec {
				y := math.Float64frombits(binary.LittleEndian.Uint64(s.mmapData[off+uint64(d)*8:]))
				dot += x * y
				na += x * x
				nb += y * y
			}
			if na == 0 || nb == 0 {
				return 1.0
			}
			return 1.0 - dot/(math.Sqrt(na)*math.Sqrt(nb))
		default:
			var dist float64
			for d, x := range qVec {
				diff := x - math.Float64frombits(binary.LittleEndian.Uint64(s.mmapData[off+uint64(d)*8:]))
				dist += diff * diff
			}
			return dist
		}
	}
	return math.MaxFloat64
}

// Search executes exact or inline-filtered HNSW search directly against the
// zero-copy mmap segment, respecting both payload filters and masked liveBits.
func (s *SealedSegment) Search(q Search, exactThreshold int) ([]Hit, QueryStats, error) {
	stats := QueryStats{}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, stats, errors.New("sealed segment closed")
	}
	if s.live == 0 {
		stats.Plan = "exact"
		return nil, stats, nil
	}
	allowed := s.postings.selectIDs(q.Filter)
	matching := s.live
	if allowed != nil {
		matching = len(allowed)
	}
	if matching == 0 {
		stats.Plan = "exact"
		return nil, stats, nil
	}
	query := graphFloat32Vector(s.header.Metric, q.Vector)
	materializeHits := func(best topK) []Hit {
		out := make([]Hit, len(best))
		// Sort ascending by better().
		for a := 0; a < len(best); a++ {
			for b := a + 1; b < len(best); b++ {
				if better(best[b], best[a]) {
					best[a], best[b] = best[b], best[a]
				}
			}
		}
		for j, c := range best {
			lbl := s.idLabel[c.id]
			out[j] = Hit{ID: c.id, Revision: c.revision, Distance: c.distance, Payload: clonePayload(s.payloads[lbl-1])}
		}
		return out
	}
	exact := func() []Hit {
		best := make(topK, 0, q.K)
		if allowed != nil {
			for id := range allowed {
				lbl := s.idLabel[id]
				if !s.isLiveLabelLocked(lbl) {
					continue
				}
				stats.DistanceComputations++
				best.offer(candidate{id: id, revision: s.revs[lbl-1], distance: s.scoreLocked(q.Vector, query, lbl)}, q.K)
			}
		} else {
			for i := 0; i < len(s.ids); i++ {
				lbl := uint64(i + 1)
				if !s.isLiveLabelLocked(lbl) {
					continue
				}
				stats.DistanceComputations++
				best.offer(candidate{id: s.ids[i], revision: s.revs[i], distance: s.scoreLocked(q.Vector, query, lbl)}, q.K)
			}
		}
		return materializeHits(best)
	}
	if q.Exact || matching <= exactThreshold || matching <= q.K {
		stats.Plan = "exact"
		return exact(), stats, nil
	}

	stats.Plan = "hnsw"
	ef := s.config.EFSearch
	if ef == 0 {
		ef = DefaultIndexConfig().EFSearch
	}
	if q.EFSearch != 0 {
		ef = q.EFSearch
	}
	var allowBits []uint64
	if allowed != nil {
		filterBits := make([]uint64, len(s.liveBits))
		for id := range allowed {
			if lbl, ok := s.idLabel[id]; ok && s.isLiveLabelLocked(lbl) {
				filterBits[lbl>>6] |= 1 << (lbl & 63)
			}
		}
		allowBits = filterBits
	} else if s.live < len(s.ids) {
		allowBits = s.liveBits
	}
	searchEF := ef
	if allowBits != nil {
		maxReachable := max(q.K, matching-1)
		if q.EFSearch != 0 {
			searchEF = min(ef, maxReachable)
		} else if allowed != nil {
			searchEF = min(ef, min(maxReachable, max(q.K*4, matching/4)))
		} else {
			searchEF = min(ef, maxReachable)
		}
	}
	maxCand := s.config.MaxCandidates
	if maxCand == 0 {
		maxCand = DefaultIndexConfig().MaxCandidates
	}
	limit := min(maxCand, len(s.ids))
	budget := min(limit, max(q.K*4, searchEF))
	if s.header.Quantization == QuantF32 {
		// Native C++ HNSW already computes exact float32 distances; avoid
		// per-candidate CGO vector fetches and rescore allocations.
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
		candidates, dists, computations, err := s.graph.SearchFilteredWithDists(query, budget, searchEF, allowBits)
		if err != nil {
			return nil, stats, err
		}
		stats.DistanceComputations += computations
		stats.Candidates += len(candidates)
		best := make(topK, 0, q.K)
		for idx, lbl := range candidates {
			if !s.isLiveLabelLocked(lbl) {
				continue
			}
			id := s.ids[lbl-1]
			if allowed != nil {
				if _, ok := allowed[id]; !ok {
					continue
				}
			}
			var dist float64
			if s.header.Quantization == QuantF32 {
				dist = float64(dists[idx])
			} else {
				stats.DistanceComputations++
				dist = s.scoreLocked(q.Vector, query, lbl)
			}
			best.offer(candidate{id: id, revision: s.revs[lbl-1], distance: dist}, q.K)
		}
		if len(best) >= need {
			return materializeHits(best), stats, nil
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

// Close releases both the C++ mmap graph and the Go mmap mapping. Safe to call repeatedly.
func (s *SealedSegment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.graph != nil {
		s.graph.Close()
		s.graph = nil
	}
	var err error
	if s.mmapData != nil {
		err = syscall.Munmap(s.mmapData)
		s.mmapData = nil
	}
	return err
}
