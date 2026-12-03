package vector

import "math"

// quantizedVec stores per-vector 8-bit uniform scalar quantization (SQ8):
// x_i ≈ min + scale * codes[i], reducing Go-side vector memory by 8x vs float64.
type quantizedVec struct {
	min   float32
	scale float32
	codes []uint8
}

func quantizeSQ8Float32(v []float32) quantizedVec {
	if len(v) == 0 {
		return quantizedVec{}
	}
	lo, hi := v[0], v[0]
	for _, x := range v[1:] {
		if x < lo {
			lo = x
		}
		if x > hi {
			hi = x
		}
	}
	codes := make([]uint8, len(v))
	span := hi - lo
	if span <= 0 || math.IsInf(float64(span), 0) || math.IsNaN(float64(span)) {
		return quantizedVec{min: lo, scale: 0, codes: codes}
	}
	scale := span / 255.0
	invScale := 255.0 / span
	for j, x := range v {
		q := int(math.Round(float64((x - lo) * invScale)))
		if q < 0 {
			q = 0
		} else if q > 255 {
			q = 255
		}
		codes[j] = uint8(q)
	}
	return quantizedVec{min: lo, scale: scale, codes: codes}
}

func sq8Distance(metric string, query []float32, qv quantizedVec) float64 {
	lo := float64(qv.min)
	scale := float64(qv.scale)
	switch metric {
	case MetricIP, MetricCosine:
		// dot(query, lo + scale*c) = lo*sum(query) + scale*sum(query[i]*c[i])
		var sumQ, sumQC float64
		for j, q := range query {
			qf := float64(q)
			sumQ += qf
			sumQC += qf * float64(qv.codes[j])
		}
		return 1.0 - (lo*sumQ + scale*sumQC)
	default:
		var d float64
		for j, q := range query {
			diff := float64(q) - (lo + scale*float64(qv.codes[j]))
			d += diff * diff
		}
		return d
	}
}

func f32Distance(metric string, query, vec []float32) float64 {
	switch metric {
	case MetricIP, MetricCosine:
		var dot float64
		for j, q := range query {
			dot += float64(q) * float64(vec[j])
		}
		return 1.0 - dot
	default:
		var d float64
		for j, q := range query {
			diff := float64(q) - float64(vec[j])
			d += diff * diff
		}
		return d
	}
}
