package vector

import (
	"errors"
	"math"
	"math/rand"
)

var ErrSplitUnbalanced = errors.New("cluster vectors cannot be split cleanly above minimum balance")

const (
	defaultSplitSampleMax = 8192
	defaultSplitMinBal    = 0.20
	defaultKMeansIters    = 20
)

func normalizeCentroid(metric string, v []float64) []float64 {
	if metric != MetricCosine {
		return v
	}
	var norm float64
	for _, x := range v {
		norm += x * x
	}
	if norm <= 0 {
		return v
	}
	inv := 1.0 / math.Sqrt(norm)
	for i := range v {
		v[i] *= inv
	}
	return v
}

// TrainSplitCentroids runs deterministic 2-means++ (seeded by seed) on up to
// 8,192 sampled vectors to compute two child centroids (left, right).
// Rejects pathological degenerate clusters whose minority ratio < minBalance.
func TrainSplitCentroids(vectors [][]float64, metric string, seed uint64, minBalance float64) ([]float64, []float64, float64, error) {
	if len(vectors) < 2 {
		return nil, nil, 0, errors.New("need at least 2 vectors to train split centroids")
	}
	dim := len(vectors[0])
	if dim == 0 {
		return nil, nil, 0, errors.New("zero vector dimension")
	}
	if minBalance <= 0 || minBalance >= 0.5 {
		minBalance = defaultSplitMinBal
	}
	rng := rand.New(rand.NewSource(int64(seed)))

	// Deterministic reservoir sample if len(vectors) > defaultSplitSampleMax.
	sample := vectors
	if len(vectors) > defaultSplitSampleMax {
		sample = make([][]float64, defaultSplitSampleMax)
		copy(sample, vectors[:defaultSplitSampleMax])
		for i := defaultSplitSampleMax; i < len(vectors); i++ {
			if j := rng.Intn(i + 1); j < defaultSplitSampleMax {
				sample[j] = vectors[i]
			}
		}
	}

	// k-means++ initialization:
	// 1) pick first center deterministically.
	c0 := normalizeCentroid(metric, append([]float64(nil), sample[rng.Intn(len(sample))]...))
	// 2) pick second center with probability proportional to squared distance (or farthest if distances degenerate).
	weights := make([]float64, len(sample))
	var totalWeight float64
	farthestIdx := 0
	farthestDist := -1.0
	for i, v := range sample {
		d := metricDistance(metric, v, c0)
		if d < 0 {
			d = 0
		}
		if d > farthestDist {
			farthestDist = d
			farthestIdx = i
		}
		w := d
		if metric == MetricCosine {
			w = d * d
		}
		weights[i] = w
		totalWeight += w
	}
	if farthestDist <= 1e-12 {
		return nil, nil, 0, ErrSplitUnbalanced
	}
	pick := farthestIdx
	if totalWeight > 0 {
		r := rng.Float64() * totalWeight
		var acc float64
		for i, w := range weights {
			acc += w
			if acc >= r {
				pick = i
				break
			}
		}
	}
	c1 := normalizeCentroid(metric, append([]float64(nil), sample[pick]...))

	// Lloyd refinement iterations.
	var n0, n1 int
	for iter := 0; iter < defaultKMeansIters; iter++ {
		sum0 := make([]float64, dim)
		sum1 := make([]float64, dim)
		n0, n1 = 0, 0
		for _, v := range sample {
			d0 := metricDistance(metric, v, c0)
			d1 := metricDistance(metric, v, c1)
			if d0 <= d1 {
				n0++
				for j, x := range v {
					sum0[j] += x
				}
			} else {
				n1++
				for j, x := range v {
					sum1[j] += x
				}
			}
		}
		if n0 == 0 || n1 == 0 {
			return nil, nil, 0, ErrSplitUnbalanced
		}
		for j := 0; j < dim; j++ {
			sum0[j] /= float64(n0)
			sum1[j] /= float64(n1)
		}
		next0 := normalizeCentroid(metric, sum0)
		next1 := normalizeCentroid(metric, sum1)
		shift := l2(c0, next0) + l2(c1, next1)
		c0, c1 = next0, next1
		if shift < 1e-9 {
			break
		}
	}

	// Verify final balance across the sample.
	n0, n1 = 0, 0
	for _, v := range sample {
		if metricDistance(metric, v, c0) <= metricDistance(metric, v, c1) {
			n0++
		} else {
			n1++
		}
	}
	balance := float64(min(n0, n1)) / float64(len(sample))
	if balance < minBalance {
		return nil, nil, balance, ErrSplitUnbalanced
	}
	// Canonicalize centroid order for reproducibility.
	if lessVec(c1, c0) {
		c0, c1 = c1, c0
	}
	return c0, c1, balance, nil
}

func lessVec(a, b []float64) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}

// SelectMergePair selects the closest pair of active shards whose combined live
// count fits within maxCombinedNodes, returning their IDs and weighted merged centroid.
func SelectMergePair(routing *ClusterRouting, liveCounts map[IndexPartitionID]int, maxCombinedNodes int) (IndexPartitionID, IndexPartitionID, []float64, bool) {
	if routing == nil || !routing.IsDynamic() || maxCombinedNodes < 0 {
		return "", "", nil, false
	}
	active := make([]ClusterShard, 0, len(routing.Shards))
	for _, s := range routing.Shards {
		if s.State == ShardActive {
			active = append(active, s)
		}
	}
	if len(active) < 2 {
		return "", "", nil, false
	}
	var bestA, bestB ClusterShard
	bestDist := math.Inf(1)
	found := false
	for i := 0; i < len(active); i++ {
		for j := i + 1; j < len(active); j++ {
			a, b := active[i], active[j]
			if liveCounts[a.ID]+liveCounts[b.ID] > maxCombinedNodes {
				continue
			}
			d := metricDistance(routing.Metric, a.Centroid, b.Centroid)
			if !found || d < bestDist || (d == bestDist && (a.ID < bestA.ID || (a.ID == bestA.ID && b.ID < bestB.ID))) {
				bestA, bestB = a, b
				bestDist = d
				found = true
			}
		}
	}
	if !found {
		return "", "", nil, false
	}
	wA := float64(liveCounts[bestA.ID])
	wB := float64(liveCounts[bestB.ID])
	if wA+wB == 0 {
		wA, wB = 1, 1
	}
	merged := make([]float64, len(bestA.Centroid))
	inv := 1.0 / (wA + wB)
	for i := range merged {
		merged[i] = (wA*bestA.Centroid[i] + wB*bestB.Centroid[i]) * inv
	}
	merged = normalizeCentroid(routing.Metric, merged)
	return bestA.ID, bestB.ID, merged, true
}
