// Package ann wraps pinned hnswlib 0.8.0 with query-local ef and counters.
// Searches share a read lock; graph mutations take the exclusive lock.
package ann

/*
#cgo CXXFLAGS: -std=c++14 -O3
#cgo darwin LDFLAGS: -lc++
#cgo linux LDFLAGS: -lstdc++
#include <stdlib.h>
#include "bridge.h"
*/
import "C"
import (
	"errors"
	"os"
	"runtime"
	"unsafe"
)

type handle struct{ p unsafe.Pointer }
type Graph struct {
	h         *handle
	dimension int
}

// Vector copies an immutable node vector, including obsolete record versions.
// Patch expansion uses this lookup without evaluating any distances.
func (g *Graph) Vector(label uint64) ([]float32, error) {
	v := make([]float32, g.dimension)
	err := nativeError(C.ann_vector(g.h.p, C.uint64_t(label), (*C.float)(unsafe.Pointer(&v[0]))))
	runtime.KeepAlive(g.h)
	return v, err
}

func nativeError(p *C.char) error {
	if p == nil {
		return nil
	}
	defer C.free(unsafe.Pointer(p))
	return errors.New(C.GoString(p))
}

const (
	MetricL2     = "l2"
	MetricIP     = "ip"
	MetricCosine = "cosine"
)

func New(d, m, ef int) (*Graph, error) {
	return NewWithMetric(d, m, ef, MetricL2)
}

func NewWithMetric(d, m, ef int, metric string) (*Graph, error) {
	if d < 1 || d > 4096 || m < 2 || m > 64 || ef < m || ef > 4096 {
		return nil, errors.New("invalid graph configuration")
	}
	var metricCode C.int
	switch metric {
	case "", MetricL2:
		metricCode = 0
	case MetricIP, MetricCosine:
		// Cosine uses InnerProductSpace over L2-normalized vectors.
		metricCode = 1
	default:
		return nil, errors.New("unsupported distance metric")
	}
	var err *C.char
	p := C.ann_new_metric(C.int(d), C.int(m), C.int(ef), metricCode, &err)
	if e := nativeError(err); e != nil {
		return nil, e
	}
	h := &handle{p: p}
	runtime.SetFinalizer(h, func(h *handle) { C.ann_free(h.p) })
	return &Graph{h: h, dimension: d}, nil
}

// OpenMmap maps an immutable HNSW graph slice [offset, offset+length) directly
// from a local file via read-only mmap without copying level0 vectors or links.
func OpenMmap(path string, offset, length uint64, d int, metric string) (*Graph, error) {
	if d < 1 || d > 4096 {
		return nil, errors.New("invalid graph dimension")
	}
	var metricCode C.int
	switch metric {
	case "", MetricL2:
		metricCode = 0
	case MetricIP, MetricCosine:
		metricCode = 1
	default:
		return nil, errors.New("unsupported distance metric")
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	var err *C.char
	p := C.ann_open_mmap(cpath, C.uint64_t(offset), C.uint64_t(length), C.int(d), metricCode, &err)
	if e := nativeError(err); e != nil {
		return nil, e
	}
	h := &handle{p: p}
	runtime.SetFinalizer(h, func(h *handle) { C.ann_free(h.p) })
	return &Graph{h: h, dimension: d}, nil
}
func (g *Graph) Add(id uint64, v []float32) error {
	if len(v) != g.dimension {
		return errors.New("invalid vector dimension")
	}
	e := nativeError(C.ann_add(g.h.p, C.uint64_t(id), (*C.float)(unsafe.Pointer(&v[0]))))
	runtime.KeepAlive(g.h)
	return e
}
func (g *Graph) Search(v []float32, k, ef int) ([]uint64, int, error) {
	return g.SearchFiltered(v, k, ef, nil)
}

// SearchFiltered runs HNSW search with an optional label allowlist bitset.
// When allowBits is non-nil, only labels with bit (label>>6, label&63) set are
// eligible for the result set while non-matching nodes remain traversable bridges.
func (g *Graph) SearchFiltered(v []float32, k, ef int, allowBits []uint64) ([]uint64, int, error) {
	ids, _, count, err := g.SearchFilteredWithDists(v, k, ef, allowBits)
	return ids, count, err
}

// SearchFilteredWithDists returns both matching labels and their exact float32
// HNSW space distances computed natively in C++, avoiding per-candidate CGO
// vector fetches when scoring in float32 mode.
func (g *Graph) SearchFilteredWithDists(v []float32, k, ef int, allowBits []uint64) ([]uint64, []float32, int, error) {
	if len(v) != g.dimension || k < 1 || k > 100000 || ef < 1 || ef > 100000 {
		return nil, nil, 0, errors.New("invalid search arguments")
	}
	ids := make([]uint64, k)
	dists := make([]float32, k)
	var n C.int
	var count C.uint64_t
	var bitsPtr *C.uint64_t
	var words C.uint64_t
	var emptyWord C.uint64_t
	if allowBits != nil {
		if len(allowBits) == 0 {
			bitsPtr = &emptyWord
			words = 0
		} else {
			bitsPtr = (*C.uint64_t)(unsafe.Pointer(&allowBits[0]))
			words = C.uint64_t(len(allowBits))
		}
	}
	e := nativeError(C.ann_search_filtered_dists(g.h.p, (*C.float)(unsafe.Pointer(&v[0])), C.int(k), C.int(ef), bitsPtr, words, (*C.uint64_t)(unsafe.Pointer(&ids[0])), (*C.float)(unsafe.Pointer(&dists[0])), &n, &count))
	runtime.KeepAlive(g.h)
	runtime.KeepAlive(allowBits)
	if e != nil {
		return nil, nil, 0, e
	}
	return ids[:int(n)], dists[:int(n)], int(count), nil
}

// SearchFilteredInto writes matching labels and native float32 distances into
// caller-provided buffers (length >= k) to avoid per-query heap allocations.
func (g *Graph) SearchFilteredInto(v []float32, k, ef int, allowBits []uint64, idsBuf []uint64, distsBuf []float32) (int, int, error) {
	if len(v) != g.dimension || k < 1 || k > 100000 || ef < 1 || ef > 100000 || len(idsBuf) < k || len(distsBuf) < k {
		return 0, 0, errors.New("invalid search arguments")
	}
	var n C.int
	var count C.uint64_t
	var bitsPtr *C.uint64_t
	var words C.uint64_t
	var emptyWord C.uint64_t
	if allowBits != nil {
		if len(allowBits) == 0 {
			bitsPtr = &emptyWord
			words = 0
		} else {
			bitsPtr = (*C.uint64_t)(unsafe.Pointer(&allowBits[0]))
			words = C.uint64_t(len(allowBits))
		}
	}
	e := nativeError(C.ann_search_filtered_dists(g.h.p, (*C.float)(unsafe.Pointer(&v[0])), C.int(k), C.int(ef), bitsPtr, words, (*C.uint64_t)(unsafe.Pointer(&idsBuf[0])), (*C.float)(unsafe.Pointer(&distsBuf[0])), &n, &count))
	runtime.KeepAlive(g.h)
	runtime.KeepAlive(allowBits)
	runtime.KeepAlive(v)
	runtime.KeepAlive(idsBuf)
	runtime.KeepAlive(distsBuf)
	if e != nil {
		return 0, 0, e
	}
	return int(n), int(count), nil
}

// ExactSearchLabelsInto performs single-CGO SIMD-accelerated exact Top-K scoring
// over an explicit list of candidate labels directly against C++ float32 vectors.
func (g *Graph) ExactSearchLabelsInto(v []float32, labels []uint64, k int, idsBuf []uint64, distsBuf []float32) (int, int, error) {
	if len(v) != g.dimension || k < 1 || k > 100000 || len(idsBuf) < k || len(distsBuf) < k {
		return 0, 0, errors.New("invalid exact search arguments")
	}
	if len(labels) == 0 {
		return 0, 0, nil
	}
	var n C.int
	var count C.uint64_t
	e := nativeError(C.ann_exact_search_labels(g.h.p, (*C.float)(unsafe.Pointer(&v[0])), (*C.uint64_t)(unsafe.Pointer(&labels[0])), C.int(len(labels)), C.int(k), (*C.uint64_t)(unsafe.Pointer(&idsBuf[0])), (*C.float)(unsafe.Pointer(&distsBuf[0])), &n, &count))
	runtime.KeepAlive(g.h)
	runtime.KeepAlive(v)
	runtime.KeepAlive(labels)
	runtime.KeepAlive(idsBuf)
	runtime.KeepAlive(distsBuf)
	if e != nil {
		return 0, 0, e
	}
	return int(n), int(count), nil
}

// ExactSearchBitsetInto performs single-CGO SIMD-accelerated exact Top-K scoring
// over every set bit in allowBits directly against C++ float32 vectors.
func (g *Graph) ExactSearchBitsetInto(v []float32, allowBits []uint64, k int, idsBuf []uint64, distsBuf []float32) (int, int, error) {
	if len(v) != g.dimension || k < 1 || k > 100000 || len(idsBuf) < k || len(distsBuf) < k {
		return 0, 0, errors.New("invalid exact bitset search arguments")
	}
	if len(allowBits) == 0 {
		return 0, 0, nil
	}
	var n C.int
	var count C.uint64_t
	e := nativeError(C.ann_exact_search_bitset(g.h.p, (*C.float)(unsafe.Pointer(&v[0])), (*C.uint64_t)(unsafe.Pointer(&allowBits[0])), C.uint64_t(len(allowBits)), C.int(k), (*C.uint64_t)(unsafe.Pointer(&idsBuf[0])), (*C.float)(unsafe.Pointer(&distsBuf[0])), &n, &count))
	runtime.KeepAlive(g.h)
	runtime.KeepAlive(v)
	runtime.KeepAlive(allowBits)
	runtime.KeepAlive(idsBuf)
	runtime.KeepAlive(distsBuf)
	if e != nil {
		return 0, 0, e
	}
	return int(n), int(count), nil
}
func (g *Graph) Export() ([]byte, error) {
	f, e := os.CreateTemp("", "vector-hnsw-*.bin")
	if e != nil {
		return nil, e
	}
	path := f.Name()
	f.Close()
	defer os.Remove(path)
	p := C.CString(path)
	defer C.free(unsafe.Pointer(p))
	e = nativeError(C.ann_save(g.h.p, p))
	runtime.KeepAlive(g.h)
	if e != nil {
		return nil, e
	}
	return os.ReadFile(path)
}

// Import accepts only bytes validated by the owning vector snapshot decoder.
func (g *Graph) Import(data []byte) error {
	f, e := os.CreateTemp("", "vector-hnsw-load-*.bin")
	if e != nil {
		return e
	}
	path := f.Name()
	defer os.Remove(path)
	if _, e = f.Write(data); e != nil {
		f.Close()
		return e
	}
	if e = f.Close(); e != nil {
		return e
	}
	p := C.CString(path)
	defer C.free(unsafe.Pointer(p))
	e = nativeError(C.ann_load(g.h.p, p))
	runtime.KeepAlive(g.h)
	return e
}

// Close releases native memory promptly. The owner must exclude concurrent use;
// after Close, the graph must not be used again. Repeated Close is harmless.
func (g *Graph) Close() {
	if g.h.p != nil {
		runtime.SetFinalizer(g.h, nil)
		C.ann_free(g.h.p)
		g.h.p = nil
	}
}

// Patch capture requires the owning index's exclusive lock. FinishPatch rolls
// the native graph back to its base and returns a reversible graph mutation.
func (g *Graph) BeginPatch() error {
	e := nativeError(C.ann_patch_begin(g.h.p))
	runtime.KeepAlive(g.h)
	return e
}
func (g *Graph) FinishPatch() ([]byte, error) {
	var out *C.char
	var size C.uint64_t
	e := nativeError(C.ann_patch_finish(g.h.p, &out, &size))
	runtime.KeepAlive(g.h)
	if e != nil {
		return nil, e
	}
	defer C.free(unsafe.Pointer(out))
	if uint64(size) > 512<<20 {
		return nil, errors.New("graph patch too large")
	}
	return C.GoBytes(unsafe.Pointer(out), C.int(size)), nil
}
func (g *Graph) ApplyPatch(data []byte, reverse bool) error {
	if len(data) == 0 || len(data) > 512<<20 {
		return errors.New("invalid graph patch size")
	}
	direction := 0
	if reverse {
		direction = 1
	}
	e := nativeError(C.ann_patch_apply(g.h.p, (*C.char)(unsafe.Pointer(&data[0])), C.uint64_t(len(data)), C.int(direction)))
	runtime.KeepAlive(g.h)
	return e
}
func (g *Graph) Metadata() ([]byte, error) {
	var out *C.char
	var size C.uint64_t
	e := nativeError(C.ann_meta_save(g.h.p, &out, &size))
	runtime.KeepAlive(g.h)
	if e != nil {
		return nil, e
	}
	defer C.free(unsafe.Pointer(out))
	return C.GoBytes(unsafe.Pointer(out), C.int(size)), nil
}
func (g *Graph) RestoreMetadata(data []byte) error {
	if len(data) == 0 || len(data) > 8192 {
		return errors.New("invalid graph metadata")
	}
	e := nativeError(C.ann_meta_load(g.h.p, (*C.char)(unsafe.Pointer(&data[0])), C.uint64_t(len(data))))
	runtime.KeepAlive(g.h)
	return e
}
