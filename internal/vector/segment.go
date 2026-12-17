package vector

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"os"
	"strings"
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
	postings bitsetPayloadIndex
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
	case QuantBQ:
		if hdr.VecLength != hdr.NodeCount*uint64(QuantBQBytesPerVector(dim)) {
			return nil, errors.New("segment bq vector section length mismatch")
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

	wordCount := (count >> 6) + 2
	ids, revs, payloads, idLabel, postings, err := decodeSegmentMeta(mapped[hdr.MetaOffset:hdr.MetaOffset+hdr.MetaLength], count, wordCount)
	if err != nil {
		return nil, err
	}

	liveBits := make([]uint64, wordCount)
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

func decodeSegmentMeta(buf []byte, expected, wordCount int) ([]string, []uint64, []map[string]string, map[string]uint64, bitsetPayloadIndex, error) {
	if len(buf) < 8 {
		return nil, nil, nil, nil, bitsetPayloadIndex{}, errors.New("truncated segment metadata")
	}
	count := int(binary.LittleEndian.Uint32(buf[0:4]))
	if count != expected {
		return nil, nil, nil, nil, bitsetPayloadIndex{}, errors.New("segment metadata record count mismatch")
	}
	pos := 8
	ids := make([]string, count)
	revs := make([]uint64, count)
	payloads := make([]map[string]string, count)
	idLabel := make(map[string]uint64, count)
	postings := newBitsetPayloadIndex(wordCount)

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
			return nil, nil, nil, nil, bitsetPayloadIndex{}, errors.New("truncated segment revision")
		}
		rev := binary.LittleEndian.Uint64(buf[pos : pos+8])
		pos += 8
		id, err := readStr()
		if err != nil {
			return nil, nil, nil, nil, bitsetPayloadIndex{}, err
		}
		if id == "" || rev == 0 {
			return nil, nil, nil, nil, bitsetPayloadIndex{}, errors.New("invalid segment record identity")
		}
		if _, dup := idLabel[id]; dup {
			return nil, nil, nil, nil, bitsetPayloadIndex{}, errors.New("duplicate record id in segment")
		}
		pCount, err := readU32()
		if err != nil {
			return nil, nil, nil, nil, bitsetPayloadIndex{}, err
		}
		var pl map[string]string
		if pCount > 0 {
			pl = make(map[string]string, pCount)
			for j := uint32(0); j < pCount; j++ {
				k, err := readStr()
				if err != nil {
					return nil, nil, nil, nil, bitsetPayloadIndex{}, err
				}
				v, err := readStr()
				if err != nil {
					return nil, nil, nil, nil, bitsetPayloadIndex{}, err
				}
				pl[k] = v
			}
		}
		lbl := uint64(i + 1)
		ids[i] = id
		revs[i] = rev
		payloads[i] = pl
		idLabel[id] = lbl
		if pl != nil {
			postings.add(lbl, pl)
		}
	}
	if pos != len(buf) {
		return nil, nil, nil, nil, bitsetPayloadIndex{}, errors.New("trailing bytes in segment metadata")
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
		s.postings.remove(label, s.payloads[idx])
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
	case QuantBQ:
		stride := uint64(QuantBQBytesPerVector(dim))
		off := s.header.VecOffset + idx*stride
		bv := decodeBQBytes(s.mmapData[off:off+stride], dim)
		return bqDistance(s.header.Metric, quantizeBQFloat32(qF32), bv)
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
// zero-copy mmap segment, respecting both pre-built bitset payload filters and
// masked liveBits. Uses single-CGO SIMD batch exact scoring for QuantF32 and
// pooled scratch buffers to eliminate hot-path allocations.
func (s *SealedSegment) Search(q Search, exactThreshold int) ([]Hit, QueryStats, error) {
	stats := QueryStats{}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, stats, errors.New("sealed segment closed")
	}
	if s.live == 0 {
		stats.Plan = "exact"
		return []Hit{}, stats, nil
	}

	var stackLabels [densePostingThreshold]uint64
	sel := s.postings.selectFilter(q.Filter, &stackLabels)
	defer sel.release()
	if len(q.FilterClauses) > 0 {
		clauseBits := make([]uint64, len(s.liveBits))
		clauseCount := 0
		checkLabel := func(lbl uint64) {
			if !s.isLiveLabelLocked(lbl) {
				return
			}
			if matchFilterClauses(s.payloads[lbl-1], q.FilterClauses) {
				clauseBits[lbl>>6] |= 1 << (lbl & 63)
				clauseCount++
			}
		}
		if sel.active {
			if sel.bits != nil {
				for wi, w := range sel.bits {
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						checkLabel(uint64(wi<<6 + bit))
					}
				}
			} else {
				for _, lbl := range sel.labels {
					checkLabel(lbl)
				}
			}
		} else {
			for wi, w := range s.liveBits {
				for w != 0 {
					bit := bits.TrailingZeros64(w)
					w &= w - 1
					checkLabel(uint64(wi<<6 + bit))
				}
			}
		}
		sel.release()
		sel = filterSelection{active: true, bits: clauseBits, count: clauseCount}
	}

	matching := s.live
	if sel.active {
		matching = sel.count
	}
	if matching == 0 {
		stats.Plan = "exact"
		return []Hit{}, stats, nil
	}

	if strings.TrimSpace(q.QueryText) != "" {
		hasVec := len(q.Vector) > 0 || len(q.VectorF32) > 0
		bm := newBM25Index()
		recs := make(map[string]Record, matching)
		addLabel := func(lbl uint64) {
			if !s.isLiveLabelLocked(lbl) {
				return
			}
			idx := int(lbl - 1)
			r := Record{ID: s.ids[idx], Revision: s.revs[idx], Payload: s.payloads[idx]}
			bm.add(r)
			recs[r.ID] = r
		}
		if sel.active {
			if sel.bits != nil {
				for wi, w := range sel.bits {
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						addLabel(uint64(wi<<6 + bit))
					}
				}
			} else {
				for _, lbl := range sel.labels {
					addLabel(lbl)
				}
			}
		} else {
			for wi, w := range s.liveBits {
				for w != 0 {
					bit := bits.TrailingZeros64(w)
					w &= w - 1
					addLabel(uint64(wi<<6 + bit))
				}
			}
		}
		if !hasVec {
			stats.Plan = "bm25"
			lex := bm.search(q.QueryText, q.TextFields, nil, q.K)
			return fuseHybridRRF(nil, lex, recs, 0, q.RRFK, q.K), stats, nil
		}
		candK := min(max(q.K*4, 50), 1000)
		denseQ := q
		denseQ.QueryText = ""
		denseQ.K = candK
		s.mu.RUnlock()
		denseHits, denseStats, err := s.Search(denseQ, exactThreshold)
		s.mu.RLock()
		if err != nil {
			return nil, denseStats, err
		}
		lex := bm.search(q.QueryText, q.TextFields, nil, candK)
		denseStats.Plan = "hybrid-rrf"
		return fuseHybridRRF(denseHits, lex, recs, q.HybridAlpha, q.RRFK, q.K), denseStats, nil
	}

	query, releaseQuery := acquireQueryFloat32(s.header.Metric, q)
	defer releaseQuery()

	qVec := q.Vector
	if s.header.Quantization == QuantF64 && len(qVec) == 0 && len(q.VectorF32) > 0 {
		qVec = make([]float64, len(q.VectorF32))
		for i, x := range q.VectorF32 {
			qVec[i] = float64(x)
		}
	}

	materializeHits := func(best topK) []Hit {
		out := make([]Hit, len(best))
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

	materializeNative := func(ids []uint64, dists []float32) []Hit {
		out := make([]Hit, len(ids))
		for j, lbl := range ids {
			idx := lbl - 1
			out[j] = Hit{
				ID:       s.ids[idx],
				Revision: s.revs[idx],
				Distance: float64(dists[j]),
				Payload:  clonePayload(s.payloads[idx]),
			}
		}
		return out
	}

	exact := func() ([]Hit, error) {
		if s.header.Quantization == QuantF32 {
			needK := min(q.K, matching)
			idsBuf, distsBuf, releaseScratch := acquireSearchScratch(needK)
			defer releaseScratch()
			var n, comps int
			var err error
			if sel.active {
				if sel.bits != nil {
					n, comps, err = s.graph.ExactSearchBitsetInto(query, sel.bits, needK, idsBuf, distsBuf)
				} else {
					n, comps, err = s.graph.ExactSearchLabelsInto(query, sel.labels, needK, idsBuf, distsBuf)
				}
			} else {
				n, comps, err = s.graph.ExactSearchBitsetInto(query, s.liveBits, needK, idsBuf, distsBuf)
			}
			if err != nil {
				return nil, err
			}
			stats.DistanceComputations += comps
			return materializeNative(idsBuf[:n], distsBuf[:n]), nil
		}

		best := make(topK, 0, q.K)
		if sel.active {
			if sel.bits != nil {
				for wi, w := range sel.bits {
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						lbl := uint64(wi<<6 | bit)
						if !s.isLiveLabelLocked(lbl) {
							continue
						}
						stats.DistanceComputations++
						idx := lbl - 1
						best.offer(candidate{id: s.ids[idx], revision: s.revs[idx], distance: s.scoreLocked(qVec, query, lbl)}, q.K)
					}
				}
			} else {
				for _, lbl := range sel.labels {
					if !s.isLiveLabelLocked(lbl) {
						continue
					}
					stats.DistanceComputations++
					idx := lbl - 1
					best.offer(candidate{id: s.ids[idx], revision: s.revs[idx], distance: s.scoreLocked(qVec, query, lbl)}, q.K)
				}
			}
		} else {
			for i := 0; i < len(s.ids); i++ {
				lbl := uint64(i + 1)
				if !s.isLiveLabelLocked(lbl) {
					continue
				}
				stats.DistanceComputations++
				best.offer(candidate{id: s.ids[i], revision: s.revs[i], distance: s.scoreLocked(qVec, query, lbl)}, q.K)
			}
		}
		return materializeHits(best), nil
	}

	if q.Exact || matching <= exactThreshold || matching <= q.K {
		stats.Plan = "exact"
		hits, err := exact()
		return hits, stats, err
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
	if sel.active {
		var releaseBits func()
		allowBits, releaseBits = sel.toBitset(len(s.liveBits))
		defer releaseBits()
	} else if s.live < len(s.ids) {
		allowBits = s.liveBits
	}
	searchEF := ef
	if allowBits != nil {
		maxReachable := max(q.K, matching-1)
		if q.EFSearch != 0 {
			searchEF = min(ef, maxReachable)
		} else if sel.active {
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
		n, computations, err := s.graph.SearchFilteredInto(query, budget, searchEF, allowBits, idsBuf, distsBuf)
		if err != nil {
			releaseScratch()
			return nil, stats, err
		}
		stats.DistanceComputations += computations
		stats.Candidates += n
		best := make(topK, 0, q.K)
		for idx := 0; idx < n; idx++ {
			lbl := idsBuf[idx]
			if !s.isLiveLabelLocked(lbl) {
				continue
			}
			if sel.active && !sel.matchesLabel(lbl) {
				continue
			}
			id := s.ids[lbl-1]
			var dist float64
			if s.header.Quantization == QuantF32 {
				dist = float64(distsBuf[idx])
			} else {
				stats.DistanceComputations++
				dist = s.scoreLocked(qVec, query, lbl)
			}
			best.offer(candidate{id: id, revision: s.revs[lbl-1], distance: dist}, q.K)
		}
		releaseScratch()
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
			hits, err := exact()
			return hits, stats, err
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
