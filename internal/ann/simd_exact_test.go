package ann

import (
	"math"
	"math/rand"
	"testing"
)

func TestInnerProductNEONAndExactSIMDParity(t *testing.T) {
	dims := []int{1, 3, 4, 7, 15, 16, 19, 31, 64, 128, 131}
	metrics := []string{MetricL2, MetricIP}

	for _, metric := range metrics {
		for _, dim := range dims {
			g, err := NewWithMetric(dim, 8, 32, metric)
			if err != nil {
				t.Fatalf("metric=%s dim=%d new: %v", metric, dim, err)
			}
			rng := rand.New(rand.NewSource(int64(dim*17 + len(metric))))
			n := 40
			vecs := make([][]float32, n)
			for i := 0; i < n; i++ {
				v := make([]float32, dim)
				for d := 0; d < dim; d++ {
					v[d] = rng.Float32()*2 - 1
				}
				vecs[i] = v
				if err := g.Add(uint64(i+1), v); err != nil {
					g.Close()
					t.Fatalf("add %d: %v", i, err)
				}
			}

			q := make([]float32, dim)
			for d := 0; d < dim; d++ {
				q[d] = rng.Float32()*2 - 1
			}

			refDist := func(a, b []float32) float32 {
				if metric == MetricIP {
					var dot float32
					for i := range a {
						dot += a[i] * b[i]
					}
					return 1.0 - dot
				}
				var sum float32
				for i := range a {
					diff := a[i] - b[i]
					sum += diff * diff
				}
				return sum
			}

			// 1. ExactSearchLabelsInto on subset of even labels.
			labels := make([]uint64, 0, n/2)
			bits := make([]uint64, (n>>6)+2)
			for i := 2; i <= n; i += 2 {
				lbl := uint64(i)
				labels = append(labels, lbl)
				bits[lbl>>6] |= 1 << (lbl & 63)
			}

			k := 5
			idsL := make([]uint64, k)
			distsL := make([]float32, k)
			gotL, compsL, err := g.ExactSearchLabelsInto(q, labels, k, idsL, distsL)
			if err != nil {
				g.Close()
				t.Fatalf("ExactSearchLabelsInto metric=%s dim=%d: %v", metric, dim, err)
			}
			if gotL != k || compsL != len(labels) {
				g.Close()
				t.Fatalf("unexpected counts: got=%d comps=%d want=%d/%d", gotL, compsL, k, len(labels))
			}

			// 2. ExactSearchBitsetInto on the identical subset must produce identical Top-K.
			idsB := make([]uint64, k)
			distsB := make([]float32, k)
			gotB, compsB, err := g.ExactSearchBitsetInto(q, bits, k, idsB, distsB)
			if err != nil {
				g.Close()
				t.Fatalf("ExactSearchBitsetInto metric=%s dim=%d: %v", metric, dim, err)
			}
			if gotB != gotL || compsB != compsL {
				g.Close()
				t.Fatalf("bitset vs labels count mismatch: %d/%d vs %d/%d", gotB, compsB, gotL, compsL)
			}
			for j := 0; j < k; j++ {
				if idsL[j] != idsB[j] {
					g.Close()
					t.Fatalf("metric=%s dim=%d rank %d id mismatch: labels=%d bitset=%d", metric, dim, j, idsL[j], idsB[j])
				}
				wantD := refDist(q, vecs[idsL[j]-1])
				if math.Abs(float64(distsL[j]-wantD)) > 1e-4 {
					g.Close()
					t.Fatalf("metric=%s dim=%d rank %d dist=%v want=%v", metric, dim, j, distsL[j], wantD)
				}
				if j > 0 && distsL[j] < distsL[j-1]-1e-6 {
					g.Close()
					t.Fatalf("metric=%s dim=%d results not sorted ascending: %v", metric, dim, distsL)
				}
			}

			// 3. SearchFilteredInto matches exact distances on returned labels.
			idsH := make([]uint64, k)
			distsH := make([]float32, k)
			gotH, _, err := g.SearchFilteredInto(q, k, 20, bits, idsH, distsH)
			if err != nil {
				g.Close()
				t.Fatalf("SearchFilteredInto metric=%s dim=%d: %v", metric, dim, err)
			}
			for j := 0; j < gotH; j++ {
				if idsH[j]%2 != 0 {
					g.Close()
					t.Fatalf("filtered HNSW returned odd label %d", idsH[j])
				}
				wantD := refDist(q, vecs[idsH[j]-1])
				if math.Abs(float64(distsH[j]-wantD)) > 1e-4 {
					g.Close()
					t.Fatalf("HNSW metric=%s dim=%d dist=%v want=%v", metric, dim, distsH[j], wantD)
				}
			}
			g.Close()
		}
	}
}
