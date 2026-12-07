package vector

import (
	"math/bits"
	"sort"
	"sync"
)

const densePostingThreshold = 64

var (
	bitsetScratchPool = sync.Pool{
		New: func() any {
			b := make([]uint64, 0, 256)
			return &b
		},
	}
	searchIDsPool = sync.Pool{
		New: func() any {
			b := make([]uint64, 0, 64)
			return &b
		},
	}
	searchDistsPool = sync.Pool{
		New: func() any {
			b := make([]float32, 0, 64)
			return &b
		},
	}
)

func acquireBitsetScratch(words int) ([]uint64, func()) {
	bp := bitsetScratchPool.Get().(*[]uint64)
	buf := *bp
	if cap(buf) < words {
		buf = make([]uint64, words)
	} else {
		buf = buf[:words]
		clear(buf)
	}
	*bp = buf
	return buf, func() { bitsetScratchPool.Put(bp) }
}

func acquireSearchScratch(k int) ([]uint64, []float32, func()) {
	ip := searchIDsPool.Get().(*[]uint64)
	ib := *ip
	if cap(ib) < k {
		ib = make([]uint64, k)
	} else {
		ib = ib[:k]
	}
	*ip = ib

	dp := searchDistsPool.Get().(*[]float32)
	db := *dp
	if cap(db) < k {
		db = make([]float32, k)
	} else {
		db = db[:k]
	}
	*dp = db

	return ib, db, func() {
		searchIDsPool.Put(ip)
		searchDistsPool.Put(dp)
	}
}

// labelPosting is an adaptive Roaring-style inverted posting list for a single
// (field, value) pair inside a segment:
//   - Sparse postings (<= 64 labels) store only a compact sorted []uint64 slice.
//   - Dense postings (> 64 labels) maintain a pre-built []uint64 bitset so
//     C++ BitsetFilter and SIMD ExactSearchBitset consume it with zero copies.
type labelPosting struct {
	labels []uint64
	bits   []uint64
	count  int
	dirty  bool // true if any entry in labels was later masked out
}

func (p *labelPosting) add(label uint64, wordCount int) {
	if p.bits != nil {
		w := int(label >> 6)
		bit := uint64(1) << (label & 63)
		if p.bits[w]&bit == 0 {
			p.bits[w] |= bit
			p.count++
		}
		return
	}
	p.labels = append(p.labels, label)
	p.count++
	if len(p.labels) > densePostingThreshold {
		p.bits = make([]uint64, wordCount)
		for _, lbl := range p.labels {
			p.bits[lbl>>6] |= 1 << (lbl & 63)
		}
		p.labels = nil
		p.dirty = false
	}
}

func (p *labelPosting) remove(label uint64) {
	if p.bits != nil {
		w := int(label >> 6)
		if w < len(p.bits) {
			bit := uint64(1) << (label & 63)
			if p.bits[w]&bit != 0 {
				p.bits[w] &^= bit
				p.count--
			}
		}
		return
	}
	idx := sort.Search(len(p.labels), func(i int) bool { return p.labels[i] >= label })
	if idx < len(p.labels) && p.labels[idx] == label {
		p.labels = append(p.labels[:idx], p.labels[idx+1:]...)
		p.count--
	}
}

func (p *labelPosting) contains(label uint64) bool {
	if p.bits != nil {
		w := int(label >> 6)
		return w < len(p.bits) && (p.bits[w]&(1<<(label&63))) != 0
	}
	idx := sort.Search(len(p.labels), func(i int) bool { return p.labels[i] >= label })
	return idx < len(p.labels) && p.labels[idx] == label
}

type bitsetPayloadIndex struct {
	wordCount int
	fields    map[string]map[string]*labelPosting
}

func newBitsetPayloadIndex(wordCount int) bitsetPayloadIndex {
	return bitsetPayloadIndex{
		wordCount: wordCount,
		fields:    map[string]map[string]*labelPosting{},
	}
}

func (idx *bitsetPayloadIndex) add(label uint64, payload map[string]string) {
	for field, value := range payload {
		vals := idx.fields[field]
		if vals == nil {
			vals = map[string]*labelPosting{}
			idx.fields[field] = vals
		}
		p := vals[value]
		if p == nil {
			p = &labelPosting{}
			vals[value] = p
		}
		p.add(label, idx.wordCount)
	}
}

func (idx *bitsetPayloadIndex) remove(label uint64, payload map[string]string) {
	for field, value := range payload {
		vals := idx.fields[field]
		if vals == nil {
			continue
		}
		if p := vals[value]; p != nil {
			p.remove(label)
			if p.count == 0 {
				delete(vals, value)
			}
		}
		if len(vals) == 0 {
			delete(idx.fields, field)
		}
	}
}

// filterSelection represents the resolved candidate set for a payload filter.
// Either labels is non-nil (sparse) or bits is non-nil (dense).
// Call release() when done to return any pooled scratch buffer.
type filterSelection struct {
	active  bool
	count   int
	labels  []uint64
	bits    []uint64
	release func()
}

func (idx *bitsetPayloadIndex) selectFilter(filter map[string]string, stackLabels *[densePostingThreshold]uint64) filterSelection {
	if len(filter) == 0 {
		return filterSelection{release: func() {}}
	}
	// Fast path: single-field filter requires zero allocations!
	if len(filter) == 1 {
		for field, value := range filter {
			p := idx.fields[field][value]
			if p == nil || p.count == 0 {
				return filterSelection{active: true, count: 0, release: func() {}}
			}
			return filterSelection{
				active:  true,
				count:   p.count,
				labels:  p.labels,
				bits:    p.bits,
				release: func() {},
			}
		}
	}

	// Multi-field filter: pick smallest posting first.
	var stackPosts [8]*labelPosting
	posts := stackPosts[:0]
	var smallest *labelPosting
	for field, value := range filter {
		p := idx.fields[field][value]
		if p == nil || p.count == 0 {
			return filterSelection{active: true, count: 0, release: func() {}}
		}
		posts = append(posts, p)
		if smallest == nil || p.count < smallest.count {
			smallest = p
		}
	}
	if smallest.bits == nil {
		// Intersect sparse smallest posting against all other postings on stack (0 heap allocs!).
		out := stackLabels[:0]
		for _, lbl := range smallest.labels {
			ok := true
			for _, p := range posts {
				if p == smallest {
					continue
				}
				if !p.contains(lbl) {
					ok = false
					break
				}
			}
			if ok {
				out = append(out, lbl)
			}
		}
		return filterSelection{active: true, count: len(out), labels: out, release: func() {}}
	}

	// All postings are dense bitsets: bitwise AND into pooled scratch buffer.
	buf, rel := acquireBitsetScratch(idx.wordCount)
	copy(buf, smallest.bits)
	for _, p := range posts {
		if p == smallest {
			continue
		}
		for w := range buf {
			buf[w] &= p.bits[w]
		}
	}
	cnt := 0
	for _, w := range buf {
		cnt += bits.OnesCount64(w)
	}
	if cnt == 0 {
		rel()
		return filterSelection{active: true, count: 0, release: func() {}}
	}
	return filterSelection{active: true, count: cnt, bits: buf, release: rel}
}

func (sel filterSelection) toBitset(wordCount int) ([]uint64, func()) {
	if sel.bits != nil {
		return sel.bits, func() {}
	}
	buf, rel := acquireBitsetScratch(wordCount)
	for _, lbl := range sel.labels {
		buf[lbl>>6] |= 1 << (lbl & 63)
	}
	return buf, rel
}

func (sel filterSelection) matchesLabel(lbl uint64) bool {
	if !sel.active {
		return true
	}
	if sel.bits != nil {
		w := int(lbl >> 6)
		return w < len(sel.bits) && (sel.bits[w]&(1<<(lbl&63))) != 0
	}
	idx := sort.Search(len(sel.labels), func(i int) bool { return sel.labels[i] >= lbl })
	return idx < len(sel.labels) && sel.labels[idx] == lbl
}
