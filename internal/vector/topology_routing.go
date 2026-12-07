package vector

import (
	"errors"
	"fmt"
	"math"
	"sort"
)

type ShardState string

const (
	ShardActive      ShardState = "active"
	ShardBackfilling ShardState = "backfilling"
	ShardSplitting   ShardState = "splitting"
	ShardMerging     ShardState = "merging"
	ShardDraining    ShardState = "draining"
	ShardRetired     ShardState = "retired"

	MaxDynamicShards = 4096
)

type ClusterShard struct {
	ID       IndexPartitionID   `json:"id"`
	Centroid []float64          `json:"centroid"`
	State    ShardState         `json:"state"`
	ParentID IndexPartitionID   `json:"parent_id,omitempty"`
	Children []IndexPartitionID `json:"children,omitempty"`
	TargetID IndexPartitionID   `json:"target_id,omitempty"`
	MinEpoch uint64             `json:"min_epoch"`
}

func isQueryableShardState(s ShardState) bool {
	return s == ShardActive || s == ShardSplitting || s == ShardMerging
}

func validShardState(s ShardState) bool {
	switch s {
	case ShardActive, ShardBackfilling, ShardSplitting, ShardMerging, ShardDraining, ShardRetired:
		return true
	default:
		return false
	}
}

// NewDynamicRouting constructs a v2 dynamic ClusterRouting table with stable
// shard IDs supporting up to MaxDynamicShards (4096) and metric-aware routing.
func NewDynamicRouting(metric string, centroids [][]float64) (*ClusterRouting, error) {
	if !validMetric(metric) {
		return nil, errors.New("unsupported routing metric")
	}
	if len(centroids) < 1 || len(centroids) > MaxDynamicShards {
		return nil, fmt.Errorf("dynamic routing requires 1..%d centroids", MaxDynamicShards)
	}
	dim := len(centroids[0])
	if dim < 1 || dim > 4096 {
		return nil, errors.New("invalid centroid dimension")
	}
	shards := make([]ClusterShard, len(centroids))
	for i, c := range centroids {
		if err := ValidateVector(c, dim); err != nil {
			return nil, err
		}
		shards[i] = ClusterShard{
			ID:       IndexPartitionID(fmt.Sprintf("index-%04d", i)),
			Centroid: append([]float64(nil), c...),
			State:    ShardActive,
			MinEpoch: 2,
		}
	}
	r := &ClusterRouting{
		Version:     2,
		Metric:      metric,
		NextShardID: uint64(len(centroids)),
		Shards:      shards,
	}
	return r, r.validate(dim)
}

func (r *ClusterRouting) validateDynamic(d int) error {
	if r.Version < 2 || len(r.Shards) < 1 || len(r.Shards) > MaxDynamicShards {
		return fmt.Errorf("dynamic routing requires version>=2 and 1..%d shards", MaxDynamicShards)
	}
	seen := make(map[IndexPartitionID]ClusterShard, len(r.Shards))
	queryable := 0
	for _, s := range r.Shards {
		if s.ID == "" {
			return errors.New("empty shard ID in dynamic routing")
		}
		if _, dup := seen[s.ID]; dup {
			return fmt.Errorf("duplicate shard ID %q", s.ID)
		}
		if !validShardState(s.State) {
			return fmt.Errorf("invalid shard state %q for %s", s.State, s.ID)
		}
		if err := ValidateVector(s.Centroid, d); err != nil {
			return err
		}
		seen[s.ID] = s
		if isQueryableShardState(s.State) {
			queryable++
		}
	}
	if queryable == 0 {
		return errors.New("dynamic routing requires at least one queryable shard")
	}
	for _, s := range r.Shards {
		if s.State == ShardSplitting {
			if len(s.Children) != 2 {
				return fmt.Errorf("splitting shard %s must reference 2 children", s.ID)
			}
			for _, cid := range s.Children {
				if _, ok := seen[cid]; !ok {
					return fmt.Errorf("splitting shard %s missing child %s", s.ID, cid)
				}
			}
		}
		if s.State == ShardMerging {
			if s.TargetID == "" {
				return fmt.Errorf("merging shard %s missing target_id", s.ID)
			}
			if _, ok := seen[s.TargetID]; !ok {
				return fmt.Errorf("merging shard %s missing target %s", s.ID, s.TargetID)
			}
		}
	}
	return nil
}

func (r *ClusterRouting) Clone() *ClusterRouting {
	if r == nil {
		return nil
	}
	cp := &ClusterRouting{
		Version:     r.Version,
		Metric:      r.Metric,
		NextShardID: r.NextShardID,
	}
	if len(r.Centers) > 0 {
		cp.Centers = make([][]float64, len(r.Centers))
		for i, c := range r.Centers {
			cp.Centers[i] = append([]float64(nil), c...)
		}
	}
	if len(r.Shards) > 0 {
		cp.Shards = make([]ClusterShard, len(r.Shards))
		for i, s := range r.Shards {
			cp.Shards[i] = ClusterShard{
				ID:       s.ID,
				Centroid: append([]float64(nil), s.Centroid...),
				State:    s.State,
				ParentID: s.ParentID,
				Children: append([]IndexPartitionID(nil), s.Children...),
				TargetID: s.TargetID,
				MinEpoch: s.MinEpoch,
			}
		}
	}
	return cp
}

func (r *ClusterRouting) ShardByID(id IndexPartitionID) (ClusterShard, bool) {
	for _, s := range r.Shards {
		if s.ID == id {
			return s, true
		}
	}
	return ClusterShard{}, false
}

func (r *ClusterRouting) allocateShardID() IndexPartitionID {
	id := IndexPartitionID(fmt.Sprintf("index-%04d", r.NextShardID))
	r.NextShardID++
	return id
}

func (r *ClusterRouting) targetDynamic(v []float64) IndexPartitionID {
	var bestID IndexPartitionID
	bestDist := math.Inf(1)
	for _, s := range r.Shards {
		if !isQueryableShardState(s.State) {
			continue
		}
		score := metricDistance(r.Metric, v, s.Centroid)
		if score < bestDist || (score == bestDist && (bestID == "" || s.ID < bestID)) {
			bestID, bestDist = s.ID, score
		}
	}
	return bestID
}

// WriteTargets returns all destination shards for a live vector write.
// During online Split or Merge, returns both the currently serving shard and
// the backfilling child/merged shard so Dual-Dispatch preserves zero-gap tail catch-up.
func (r *ClusterRouting) WriteTargets(v []float64) []IndexPartitionID {
	primary := r.target(v)
	if primary == "" {
		return nil
	}
	if !r.IsDynamic() {
		return []IndexPartitionID{primary}
	}
	shard, ok := r.ShardByID(primary)
	if !ok {
		return []IndexPartitionID{primary}
	}
	switch shard.State {
	case ShardSplitting:
		var bestChild IndexPartitionID
		bestDist := math.Inf(1)
		for _, cid := range shard.Children {
			c, ok := r.ShardByID(cid)
			if !ok {
				continue
			}
			d := metricDistance(r.Metric, v, c.Centroid)
			if d < bestDist || (d == bestDist && (bestChild == "" || cid < bestChild)) {
				bestChild, bestDist = cid, d
			}
		}
		if bestChild != "" && bestChild != primary {
			return []IndexPartitionID{primary, bestChild}
		}
	case ShardMerging:
		if shard.TargetID != "" && shard.TargetID != primary {
			return []IndexPartitionID{primary, shard.TargetID}
		}
	}
	return []IndexPartitionID{primary}
}

func metricDistanceF32ToF64(metric string, a []float32, b []float64) float64 {
	switch metric {
	case MetricIP:
		var dot float64
		for i, x := range a {
			dot += float64(x) * b[i]
		}
		return 1.0 - dot
	case MetricCosine:
		var dot, na, nb float64
		for i, x := range a {
			fx := float64(x)
			y := b[i]
			dot += fx * y
			na += fx * fx
			nb += y * y
		}
		if na == 0 || nb == 0 {
			return 1.0
		}
		return 1.0 - dot/(math.Sqrt(na)*math.Sqrt(nb))
	default:
		var sum float64
		for i, x := range a {
			diff := float64(x) - b[i]
			sum += diff * diff
		}
		return sum
	}
}

// QueryShardsF32 returns all queryable shards ranked closest-centroid-first for a float32 query vector.
func (r *ClusterRouting) QueryShardsF32(v []float32) []IndexPartitionID {
	type scored struct {
		id   IndexPartitionID
		dist float64
	}
	if !r.IsDynamic() {
		list := make([]scored, len(r.Centers))
		for i, c := range r.Centers {
			list[i] = scored{id: IndexPartitionID(fmt.Sprintf("index-%04d", i)), dist: metricDistanceF32ToF64(r.Metric, v, c)}
		}
		sort.Slice(list, func(a, b int) bool {
			if list[a].dist == list[b].dist {
				return list[a].id < list[b].id
			}
			return list[a].dist < list[b].dist
		})
		out := make([]IndexPartitionID, len(list))
		for i, s := range list {
			out[i] = s.id
		}
		return out
	}
	list := make([]scored, 0, len(r.Shards))
	for _, s := range r.Shards {
		if !isQueryableShardState(s.State) {
			continue
		}
		list = append(list, scored{id: s.ID, dist: metricDistanceF32ToF64(r.Metric, v, s.Centroid)})
	}
	sort.Slice(list, func(a, b int) bool {
		if list[a].dist == list[b].dist {
			return list[a].id < list[b].id
		}
		return list[a].dist < list[b].dist
	})
	out := make([]IndexPartitionID, len(list))
	for i, s := range list {
		out[i] = s.id
	}
	return out
}

// QueryShards returns all queryable shards ranked closest-centroid-first for v.
func (r *ClusterRouting) QueryShards(v []float64) []IndexPartitionID {
	type scored struct {
		id   IndexPartitionID
		dist float64
	}
	if !r.IsDynamic() {
		list := make([]scored, len(r.Centers))
		for i, c := range r.Centers {
			list[i] = scored{id: IndexPartitionID(fmt.Sprintf("index-%04d", i)), dist: metricDistance(r.Metric, v, c)}
		}
		sort.Slice(list, func(a, b int) bool {
			if list[a].dist == list[b].dist {
				return list[a].id < list[b].id
			}
			return list[a].dist < list[b].dist
		})
		out := make([]IndexPartitionID, len(list))
		for i, s := range list {
			out[i] = s.id
		}
		return out
	}
	list := make([]scored, 0, len(r.Shards))
	for _, s := range r.Shards {
		if !isQueryableShardState(s.State) {
			continue
		}
		list = append(list, scored{id: s.ID, dist: metricDistance(r.Metric, v, s.Centroid)})
	}
	sort.Slice(list, func(a, b int) bool {
		if list[a].dist == list[b].dist {
			return list[a].id < list[b].id
		}
		return list[a].dist < list[b].dist
	})
	out := make([]IndexPartitionID, len(list))
	for i, s := range list {
		out[i] = s.id
	}
	return out
}

// ActiveShardIDs returns all non-retired shard IDs that need dispatch/placement tracking.
func (r *ClusterRouting) ActiveShardIDs() []IndexPartitionID {
	if !r.IsDynamic() {
		out := make([]IndexPartitionID, len(r.Centers))
		for i := range r.Centers {
			out[i] = IndexPartitionID(fmt.Sprintf("index-%04d", i))
		}
		return out
	}
	out := make([]IndexPartitionID, 0, len(r.Shards))
	for _, s := range r.Shards {
		if s.State != ShardRetired {
			out = append(out, s.ID)
		}
	}
	return out
}
