package vector

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// bqVec stores a 1-bit-per-dimension binary quantized representation of a vector
// packed into 64-bit words (32x smaller than float32 and 64x smaller than float64).
type bqVec struct {
	words []uint64
	dim   int
}

func bqWordCount(dim int) int {
	return (dim + 63) / 64
}

// QuantBQBytesPerVector returns the packed binary code size in bytes for a given
// dimension (aligned to 64-bit words for popcount SIMD/SWAR scoring).
func QuantBQBytesPerVector(dim int) int {
	return bqWordCount(dim) * 8
}

func quantizeBQFloat32(v []float32) bqVec {
	words := make([]uint64, bqWordCount(len(v)))
	for j, x := range v {
		if x >= 0 {
			words[j>>6] |= 1 << (uint(j) & 63)
		}
	}
	return bqVec{words: words, dim: len(v)}
}

func quantizeBQFloat64(v []float64) bqVec {
	words := make([]uint64, bqWordCount(len(v)))
	for j, x := range v {
		if x >= 0 {
			words[j>>6] |= 1 << (uint(j) & 63)
		}
	}
	return bqVec{words: words, dim: len(v)}
}

func bqHamming(a, b bqVec) int {
	n := min(len(a.words), len(b.words))
	var total int
	for j := 0; j < n; j++ {
		total += bits.OnesCount64(a.words[j] ^ b.words[j])
	}
	return total
}

// bqDistance computes a normalized Hamming-based distance in [0, 2] using
// hardware POPCNT instructions. For cosine/IP spaces, 1 - cos(pi * h / d)
// preserves exact Hamming ordering while matching cosine scale.
func bqDistance(metric string, a, b bqVec) float64 {
	if a.dim == 0 || b.dim == 0 {
		return 1.0
	}
	h := float64(bqHamming(a, b)) / float64(a.dim)
	if metric == MetricCosine || metric == MetricIP {
		return 1.0 - math.Cos(math.Pi*h)
	}
	return h
}

func encodeBQBytes(v bqVec) []byte {
	buf := make([]byte, len(v.words)*8)
	for j, w := range v.words {
		binary.LittleEndian.PutUint64(buf[j*8:], w)
	}
	return buf
}

func decodeBQBytes(data []byte, dim int) bqVec {
	wc := bqWordCount(dim)
	words := make([]uint64, wc)
	for j := 0; j < wc; j++ {
		words[j] = binary.LittleEndian.Uint64(data[j*8:])
	}
	return bqVec{words: words, dim: dim}
}
