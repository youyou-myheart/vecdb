package vector

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type SplitMergePolicy struct {
	MaxShardNodes      int           `json:"max_shard_nodes"`
	MergeMaxNodes      int           `json:"merge_max_nodes"`
	MinSplitBalance    float64       `json:"min_split_balance"`
	MaxConcurrentTasks int           `json:"max_concurrent_tasks"`
	DrainGracePeriod   time.Duration `json:"drain_grace_period"`
}

func DefaultSplitMergePolicy() SplitMergePolicy {
	return SplitMergePolicy{
		MaxShardNodes:      100000,
		MergeMaxNodes:      25000,
		MinSplitBalance:    defaultSplitMinBal,
		MaxConcurrentTasks: 2,
		DrainGracePeriod:   10 * time.Millisecond,
	}
}

type TopologyPhase string

const (
	PhasePrepare  TopologyPhase = "prepare"
	PhaseBackfill TopologyPhase = "backfill"
	PhaseCatchup  TopologyPhase = "catchup"
	PhaseCutover  TopologyPhase = "cutover"
	PhaseRetire   TopologyPhase = "retire"
	PhaseDone     TopologyPhase = "done"
	PhaseAborted  TopologyPhase = "aborted"
)

type TopologyTask struct {
	ID         string             `json:"id"`
	Kind       string             `json:"kind"` // "split" | "merge"
	Phase      TopologyPhase      `json:"phase"`
	Sources    []IndexPartitionID `json:"sources"`
	Targets    []IndexPartitionID `json:"targets"`
	EpochStart uint64             `json:"epoch_start"`
	EpochEnd   uint64             `json:"epoch_end,omitempty"`
	CreatedMS  int64              `json:"created_ms"`
	UpdatedMS  int64              `json:"updated_ms"`
	Error      string             `json:"error,omitempty"`
}

type globalRecordState struct {
	revision uint64
	deleted  bool
	shard    IndexPartitionID
}

type managedShard struct {
	idx      *SegmentedIndex
	inFlight sync.WaitGroup
}

// DynamicShardedIndex manages a dynamic collection of SegmentedIndex shards
// governed by ClusterRouting v2, supporting zero-downtime 5-phase Online Split
// and Online Merge (PREPARE -> BACKFILL .vseg -> CATCHUP -> CUTOVER -> RETIRE)
// with Dual-Dispatch tail convergence and continuous MinVisible guarantees.
type DynamicShardedIndex struct {
	mu          sync.RWMutex
	closed      bool
	dimension   int
	config      IndexConfig
	segPolicy   SegmentPolicy
	topoPolicy  SplitMergePolicy
	routing     *ClusterRouting
	shards      map[IndexPartitionID]*managedShard
	records     map[string]globalRecordState
	tasks       map[string]*TopologyTask
	cache       *SegmentCache
	ownsCache   bool
	objects     *Objects
	namespace   string
	taskSeq     atomic.Uint64
	activeTasks int
}

func NewDynamicShardedIndex(
	dim int,
	cfg IndexConfig,
	segPolicy SegmentPolicy,
	topoPolicy SplitMergePolicy,
	routing *ClusterRouting,
	cache *SegmentCache,
	objects *Objects,
	namespace string,
) (*DynamicShardedIndex, error) {
	if dim < 1 || dim > 4096 {
		return nil, errors.New("invalid dimension")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if routing == nil {
		origin := make([]float64, dim)
		var err error
		routing, err = NewDynamicRouting(cfg.Metric, [][]float64{origin})
		if err != nil {
			return nil, err
		}
	} else {
		routing = routing.Clone()
		if !routing.IsDynamic() {
			var err error
			routing, err = NewDynamicRouting(cfg.Metric, routing.Centers)
			if err != nil {
				return nil, err
			}
		}
		if err := routing.validate(dim); err != nil {
			return nil, err
		}
	}
	if topoPolicy.MaxShardNodes <= 0 {
		topoPolicy.MaxShardNodes = DefaultSplitMergePolicy().MaxShardNodes
	}
	if topoPolicy.MergeMaxNodes < 0 {
		topoPolicy.MergeMaxNodes = 0
	}
	if topoPolicy.MinSplitBalance <= 0 || topoPolicy.MinSplitBalance >= 0.5 {
		topoPolicy.MinSplitBalance = defaultSplitMinBal
	}
	if topoPolicy.MaxConcurrentTasks <= 0 {
		topoPolicy.MaxConcurrentTasks = 2
	}
	ownsCache := false
	if cache == nil {
		var err error
		cache, err = NewSegmentCache("")
		if err != nil {
			return nil, err
		}
		ownsCache = true
	}

	shards := make(map[IndexPartitionID]*managedShard, len(routing.Shards))
	for _, s := range routing.Shards {
		if s.State == ShardRetired {
			continue
		}
		idx, err := NewSegmentedIndex(dim, cfg, segPolicy, cache)
		if err != nil {
			for _, open := range shards {
				_ = open.idx.Close()
			}
			if ownsCache {
				_ = cache.Close()
			}
			return nil, err
		}
		shards[s.ID] = &managedShard{idx: idx}
	}

	return &DynamicShardedIndex{
		dimension:  dim,
		config:     cfg,
		segPolicy:  segPolicy,
		topoPolicy: topoPolicy,
		routing:    routing,
		shards:     shards,
		records:    map[string]globalRecordState{},
		tasks:      map[string]*TopologyTask{},
		cache:      cache,
		ownsCache:  ownsCache,
		objects:    objects,
		namespace:  namespace,
	}, nil
}

func (d *DynamicShardedIndex) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	shards := d.shards
	d.shards = nil
	d.mu.Unlock()

	for _, s := range shards {
		s.inFlight.Wait()
		_ = s.idx.Close()
	}
	if d.ownsCache && d.cache != nil {
		return d.cache.Close()
	}
	return nil
}

func (d *DynamicShardedIndex) Routing() *ClusterRouting {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.routing.Clone()
}

func (d *DynamicShardedIndex) Tasks() []TopologyTask {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]TopologyTask, 0, len(d.tasks))
	for _, t := range d.tasks {
		cp := *t
		cp.Sources = append([]IndexPartitionID(nil), t.Sources...)
		cp.Targets = append([]IndexPartitionID(nil), t.Targets...)
		out = append(out, cp)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}

// LiveCounts returns live record count per non-retired shard.
func (d *DynamicShardedIndex) LiveCounts() map[IndexPartitionID]int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make(map[IndexPartitionID]int, len(d.shards))
	for id, s := range d.shards {
		out[id] = s.idx.Stats().Live
	}
	return out
}

func (d *DynamicShardedIndex) TotalLive() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	total := 0
	for _, st := range d.records {
		if !st.deleted {
			total++
		}
	}
	return total
}

// Apply routes each record to its current WriteTargets (including Dual-Dispatch
// targets during Split/Merge) and emits targeted cross-cluster tombstones to
// any previous owner shard.
func (d *DynamicShardedIndex) Apply(batch []Record) error {
	if err := validateBatch(batch, d.dimension); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return errors.New("dynamic sharded index closed")
	}

	// Coalesce batch to highest revision strictly newer than global state.
	latest := make(map[string]Record, len(batch))
	for _, r := range batch {
		if r.Revision > d.records[r.ID].revision && r.Revision > latest[r.ID].Revision {
			latest[r.ID] = r
		}
	}
	if len(latest) == 0 {
		return nil
	}

	perShard := make(map[IndexPartitionID][]Record)
	for _, r := range latest {
		prev := d.records[r.ID]
		if r.Deleted {
			tomb := Record{ID: r.ID, Revision: r.Revision, Deleted: true}
			for id := range d.shards {
				perShard[id] = append(perShard[id], tomb)
			}
			d.records[r.ID] = globalRecordState{revision: r.Revision, deleted: true}
			continue
		}
		targets := d.routing.WriteTargets(r.Vector)
		if len(targets) == 0 {
			return errors.New("no write target in dynamic routing")
		}
		primary := targets[0]
		inTargets := make(map[IndexPartitionID]bool, len(targets))
		for _, tid := range targets {
			perShard[tid] = append(perShard[tid], r)
			inTargets[tid] = true
		}
		// Targeted tombstone to old shard on cross-cluster move.
		if prev.revision > 0 && !prev.deleted && prev.shard != "" && !inTargets[prev.shard] {
			if _, ok := d.shards[prev.shard]; ok {
				perShard[prev.shard] = append(perShard[prev.shard], Record{ID: r.ID, Revision: r.Revision, Deleted: true})
			}
		}
		d.records[r.ID] = globalRecordState{revision: r.Revision, deleted: false, shard: primary}
	}

	for id, recs := range perShard {
		ms := d.shards[id]
		if ms == nil {
			continue
		}
		if err := ms.idx.Apply(recs); err != nil {
			return err
		}
	}
	return nil
}

// Search fans out across queryable shards ordered by closest centroid (or caller's
// explicit IndexPartitions), enforces continuous MinVisible across topology cutovers,
// and deduplicates merged Top-K hits.
func (d *DynamicShardedIndex) Search(q Search) ([]Hit, QueryStats, error) {
	if err := validateQuery(q, d.dimension); err != nil {
		return nil, QueryStats{}, err
	}
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, QueryStats{}, errors.New("dynamic sharded index closed")
	}
	if q.MinVisible != nil {
		if d.records[q.MinVisible.ID].revision < q.MinVisible.Revision {
			d.mu.RUnlock()
			return nil, QueryStats{}, ErrNotVisible
		}
	}

	orderedIDs := d.routing.QueryShards(q.Vector)
	if len(q.IndexPartitions) > 0 {
		allowed := make(map[IndexPartitionID]bool, len(orderedIDs))
		for _, id := range orderedIDs {
			allowed[id] = true
		}
		filtered := make([]IndexPartitionID, 0, len(q.IndexPartitions))
		for _, id := range q.IndexPartitions {
			if !allowed[id] {
				d.mu.RUnlock()
				return nil, QueryStats{}, ErrInvalidSearchPartitions
			}
			filtered = append(filtered, id)
		}
		orderedIDs = filtered
	}

	targetShards := make([]*managedShard, 0, len(orderedIDs))
	for _, id := range orderedIDs {
		if s := d.shards[id]; s != nil {
			s.inFlight.Add(1)
			targetShards = append(targetShards, s)
		}
	}
	d.mu.RUnlock()
	defer func() {
		for _, s := range targetShards {
			s.inFlight.Done()
		}
	}()

	subQ := q
	subQ.MinVisible = nil
	subQ.IndexPartitions = nil

	type shardRes struct {
		hits  []Hit
		stats QueryStats
		err   error
	}
	results := make([]shardRes, len(targetShards))
	if len(targetShards) <= 1 {
		for i, s := range targetShards {
			results[i].hits, results[i].stats, results[i].err = s.idx.SearchWithStats(subQ)
		}
	} else {
		var wg sync.WaitGroup
		wg.Add(len(targetShards) - 1)
		for i := 1; i < len(targetShards); i++ {
			go func(idx int, seg *SegmentedIndex) {
				defer wg.Done()
				results[idx].hits, results[idx].stats, results[idx].err = seg.SearchWithStats(subQ)
			}(i, targetShards[i].idx)
		}
		results[0].hits, results[0].stats, results[0].err = targetShards[0].idx.SearchWithStats(subQ)
		wg.Wait()
	}

	var totalStats QueryStats
	bestByID := make(map[string]Hit, q.K*2)
	for _, r := range results {
		if r.err != nil {
			return nil, totalStats, r.err
		}
		totalStats.DistanceComputations += r.stats.DistanceComputations
		totalStats.Candidates += r.stats.Candidates
		if r.stats.Fallback {
			totalStats.Fallback = true
		}
		if totalStats.Plan == "" {
			totalStats.Plan = r.stats.Plan
		} else if r.stats.Plan == "hnsw" && totalStats.Plan == "exact" {
			totalStats.Plan = "hnsw"
		}
		for _, h := range r.hits {
			old, exists := bestByID[h.ID]
			if !exists || h.Revision > old.Revision || (h.Revision == old.Revision && h.Distance < old.Distance) {
				bestByID[h.ID] = h
			}
		}
	}

	// Filter against latest global version/tombstone state to prevent stale cross-cutover hits.
	d.mu.RLock()
	merged := make([]Hit, 0, len(bestByID))
	for _, h := range bestByID {
		st := d.records[h.ID]
		if st.deleted || h.Revision < st.revision {
			continue
		}
		merged = append(merged, h)
	}
	d.mu.RUnlock()

	sort.Slice(merged, func(a, b int) bool {
		if merged[a].Distance == merged[b].Distance {
			return merged[a].ID < merged[b].ID
		}
		return merged[a].Distance < merged[b].Distance
	})
	if len(merged) > q.K {
		merged = merged[:q.K]
	}
	if totalStats.Plan == "" {
		totalStats.Plan = "exact"
	}
	return merged, totalStats, nil
}

// PrepareSplit executes Phase 1 (PREPARE): trains 2 child centroids via 2-means++,
// transitions parent -> ShardSplitting, allocates children C1/C2 (ShardBackfilling),
// and enables Dual-Dispatch while queries continue uninterrupted on parent.
func (d *DynamicShardedIndex) PrepareSplit(ctx context.Context, parentID IndexPartitionID) (*TopologyTask, []float64, []float64, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, nil, nil, errors.New("dynamic sharded index closed")
	}
	parentShard, ok := d.routing.ShardByID(parentID)
	if !ok || parentShard.State != ShardActive {
		d.mu.RUnlock()
		return nil, nil, nil, fmt.Errorf("shard %s is not active for split", parentID)
	}
	parentIdx := d.shards[parentID].idx
	metric := d.routing.Metric
	epoch := d.routing.Version
	d.mu.RUnlock()

	recs, err := parentIdx.Snapshot()
	if err != nil {
		return nil, nil, nil, err
	}
	vecs := make([][]float64, 0, len(recs))
	for _, r := range recs {
		if !r.Deleted && len(r.Vector) == d.dimension {
			vecs = append(vecs, r.Vector)
		}
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(fmt.Sprintf("%s:%d", parentID, epoch)))
	leftC, rightC, _, err := TrainSplitCentroids(vecs, metric, h.Sum64(), d.topoPolicy.MinSplitBalance)
	if err != nil {
		return nil, nil, nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, nil, nil, errors.New("dynamic sharded index closed")
	}
	if d.activeTasks >= d.topoPolicy.MaxConcurrentTasks {
		return nil, nil, nil, ErrConflict
	}
	if len(d.routing.Shards)+2 > MaxDynamicShards {
		return nil, nil, nil, fmt.Errorf("dynamic shard limit (%d) reached", MaxDynamicShards)
	}
	pIdx := -1
	for i := range d.routing.Shards {
		if d.routing.Shards[i].ID == parentID {
			pIdx = i
			break
		}
	}
	if pIdx < 0 || d.routing.Shards[pIdx].State != ShardActive {
		return nil, nil, nil, ErrConflict
	}

	next := d.routing.Clone()
	next.Version++
	c1 := next.allocateShardID()
	c2 := next.allocateShardID()

	idx1, err := NewSegmentedIndex(d.dimension, d.config, d.segPolicy, d.cache)
	if err != nil {
		return nil, nil, nil, err
	}
	idx2, err := NewSegmentedIndex(d.dimension, d.config, d.segPolicy, d.cache)
	if err != nil {
		_ = idx1.Close()
		return nil, nil, nil, err
	}

	next.Shards[pIdx].State = ShardSplitting
	next.Shards[pIdx].Children = []IndexPartitionID{c1, c2}
	next.Shards = append(next.Shards,
		ClusterShard{ID: c1, Centroid: leftC, State: ShardBackfilling, ParentID: parentID, MinEpoch: next.Version},
		ClusterShard{ID: c2, Centroid: rightC, State: ShardBackfilling, ParentID: parentID, MinEpoch: next.Version},
	)
	if err := next.validate(d.dimension); err != nil {
		_ = idx1.Close()
		_ = idx2.Close()
		return nil, nil, nil, err
	}

	d.routing = next
	d.shards[c1] = &managedShard{idx: idx1}
	d.shards[c2] = &managedShard{idx: idx2}
	d.activeTasks++
	nowMS := time.Now().UnixMilli()
	task := &TopologyTask{
		ID:         fmt.Sprintf("split-%06d", d.taskSeq.Add(1)),
		Kind:       "split",
		Phase:      PhasePrepare,
		Sources:    []IndexPartitionID{parentID},
		Targets:    []IndexPartitionID{c1, c2},
		EpochStart: next.Version,
		CreatedMS:  nowMS,
		UpdatedMS:  nowMS,
	}
	d.tasks[task.ID] = task
	cp := *task
	return &cp, leftC, rightC, nil
}

// SplitShard executes the full zero-downtime 5-phase online Split:
// PREPARE -> BACKFILL (.vseg mmap) -> CATCHUP -> CUTOVER -> RETIRE.
// Any failure before CUTOVER rolls back safely via AbortTask.
func (d *DynamicShardedIndex) SplitShard(ctx context.Context, parentID IndexPartitionID) (TopologyTask, error) {
	task, leftC, rightC, err := d.PrepareSplit(ctx, parentID)
	if err != nil {
		return TopologyTask{}, err
	}
	c1, c2 := task.Targets[0], task.Targets[1]
	rollback := true
	defer func() {
		if rollback {
			_ = d.AbortTask(task.ID, err)
		}
	}()

	// Phase 2: BACKFILL — lock-free .vseg split from parent snapshot + mmap mount on children.
	d.setTaskPhase(task.ID, PhaseBackfill)
	d.mu.RLock()
	parentIdx := d.shards[parentID].idx
	idx1 := d.shards[c1].idx
	idx2 := d.shards[c2].idx
	metric := d.routing.Metric
	d.mu.RUnlock()

	recs, err := parentIdx.Snapshot()
	if err != nil {
		return TopologyTask{}, err
	}
	var leftRecs, rightRecs []Record
	for _, r := range recs {
		if r.Deleted {
			continue
		}
		if metricDistance(metric, r.Vector, leftC) <= metricDistance(metric, r.Vector, rightC) {
			leftRecs = append(leftRecs, r)
		} else {
			rightRecs = append(rightRecs, r)
		}
	}

	mountBackfill := func(targetID IndexPartitionID, targetIdx *SegmentedIndex, part []Record) error {
		if len(part) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		segBytes, err := targetIdx.BuildSealed(ctx, 1, part)
		if err != nil {
			return err
		}
		m := Manifest{Format: SegmentFormatV1, Size: int64(len(segBytes)), Dimension: d.dimension}
		if d.objects != nil {
			m, err = d.objects.SaveSegment(ctx, d.namespace+string(targetID)+"/", d.dimension, segBytes, nil)
			if err != nil {
				return err
			}
		}
		return targetIdx.MountSealed(1, m, segBytes)
	}
	if err = mountBackfill(c1, idx1, leftRecs); err != nil {
		return TopologyTask{}, err
	}
	if err = mountBackfill(c2, idx2, rightRecs); err != nil {
		return TopologyTask{}, err
	}

	// Phase 3: CATCHUP — ensure any late records on parent are reflected on children (idempotent by Revision).
	d.setTaskPhase(task.ID, PhaseCatchup)
	tailRecs, err := parentIdx.Snapshot()
	if err != nil {
		return TopologyTask{}, err
	}
	var tailLeft, tailRight []Record
	for _, r := range tailRecs {
		if r.Deleted {
			tailLeft = append(tailLeft, r)
			tailRight = append(tailRight, r)
		} else if metricDistance(metric, r.Vector, leftC) <= metricDistance(metric, r.Vector, rightC) {
			tailLeft = append(tailLeft, r)
		} else {
			tailRight = append(tailRight, r)
		}
	}
	if len(tailLeft) > 0 {
		if err = idx1.Apply(tailLeft); err != nil {
			return TopologyTask{}, err
		}
	}
	if len(tailRight) > 0 {
		if err = idx2.Apply(tailRight); err != nil {
			return TopologyTask{}, err
		}
	}

	// Phase 4: CUTOVER — atomic epoch advance: C1/C2 active, parent draining.
	if err = d.cutoverTask(task.ID); err != nil {
		return TopologyTask{}, err
	}
	rollback = false

	// Phase 5: RETIRE — drain grace wait, then close & retire parent shard.
	d.retireTask(task.ID)
	d.mu.RLock()
	final := *d.tasks[task.ID]
	d.mu.RUnlock()
	return final, nil
}

// MergeShards executes the symmetric zero-downtime 5-phase online Merge
// (a + b -> M): PREPARE -> BACKFILL (.vseg union) -> CATCHUP -> CUTOVER -> RETIRE.
func (d *DynamicShardedIndex) MergeShards(ctx context.Context, shardA, shardB IndexPartitionID, mergedCentroid []float64) (TopologyTask, error) {
	if err := ctx.Err(); err != nil {
		return TopologyTask{}, err
	}
	if shardA == shardB {
		return TopologyTask{}, errors.New("cannot merge a shard with itself")
	}
	if err := ValidateVector(mergedCentroid, d.dimension); err != nil {
		return TopologyTask{}, err
	}

	// Phase 1: PREPARE
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return TopologyTask{}, errors.New("dynamic sharded index closed")
	}
	if d.activeTasks >= d.topoPolicy.MaxConcurrentTasks {
		d.mu.Unlock()
		return TopologyTask{}, ErrConflict
	}
	iA, iB := -1, -1
	for i, s := range d.routing.Shards {
		if s.ID == shardA {
			iA = i
		}
		if s.ID == shardB {
			iB = i
		}
	}
	if iA < 0 || iB < 0 || d.routing.Shards[iA].State != ShardActive || d.routing.Shards[iB].State != ShardActive {
		d.mu.Unlock()
		return TopologyTask{}, errors.New("both source shards must be active for merge")
	}
	next := d.routing.Clone()
	next.Version++
	targetID := next.allocateShardID()
	targetIdx, err := NewSegmentedIndex(d.dimension, d.config, d.segPolicy, d.cache)
	if err != nil {
		d.mu.Unlock()
		return TopologyTask{}, err
	}
	next.Shards[iA].State = ShardMerging
	next.Shards[iA].TargetID = targetID
	next.Shards[iB].State = ShardMerging
	next.Shards[iB].TargetID = targetID
	next.Shards = append(next.Shards, ClusterShard{
		ID:       targetID,
		Centroid: append([]float64(nil), mergedCentroid...),
		State:    ShardBackfilling,
		MinEpoch: next.Version,
	})
	if err := next.validate(d.dimension); err != nil {
		_ = targetIdx.Close()
		d.mu.Unlock()
		return TopologyTask{}, err
	}
	d.routing = next
	d.shards[targetID] = &managedShard{idx: targetIdx}
	d.activeTasks++
	nowMS := time.Now().UnixMilli()
	task := &TopologyTask{
		ID:         fmt.Sprintf("merge-%06d", d.taskSeq.Add(1)),
		Kind:       "merge",
		Phase:      PhasePrepare,
		Sources:    []IndexPartitionID{shardA, shardB},
		Targets:    []IndexPartitionID{targetID},
		EpochStart: next.Version,
		CreatedMS:  nowMS,
		UpdatedMS:  nowMS,
	}
	d.tasks[task.ID] = task
	idxA := d.shards[shardA].idx
	idxB := d.shards[shardB].idx
	d.mu.Unlock()

	rollback := true
	defer func() {
		if rollback {
			_ = d.AbortTask(task.ID, err)
		}
	}()

	// Phase 2: BACKFILL — union live records from A and B into one compact .vseg and mount via mmap.
	d.setTaskPhase(task.ID, PhaseBackfill)
	recsA, err := idxA.Snapshot()
	if err != nil {
		return TopologyTask{}, err
	}
	recsB, err := idxB.Snapshot()
	if err != nil {
		return TopologyTask{}, err
	}
	var combined []Record
	for _, r := range recsA {
		if !r.Deleted {
			combined = append(combined, r)
		}
	}
	for _, r := range recsB {
		if !r.Deleted {
			combined = append(combined, r)
		}
	}
	if len(combined) > 0 {
		segBytes, buildErr := targetIdx.BuildSealed(ctx, 1, combined)
		if buildErr != nil {
			err = buildErr
			return TopologyTask{}, err
		}
		m := Manifest{Format: SegmentFormatV1, Size: int64(len(segBytes)), Dimension: d.dimension}
		if d.objects != nil {
			m, err = d.objects.SaveSegment(ctx, d.namespace+string(targetID)+"/", d.dimension, segBytes, nil)
			if err != nil {
				return TopologyTask{}, err
			}
		}
		if err = targetIdx.MountSealed(1, m, segBytes); err != nil {
			return TopologyTask{}, err
		}
	}

	// Phase 3: CATCHUP
	d.setTaskPhase(task.ID, PhaseCatchup)
	tailA, err := idxA.Snapshot()
	if err != nil {
		return TopologyTask{}, err
	}
	tailB, err := idxB.Snapshot()
	if err != nil {
		return TopologyTask{}, err
	}
	if err = targetIdx.Apply(append(tailA, tailB...)); err != nil {
		return TopologyTask{}, err
	}

	// Phase 4: CUTOVER
	if err = d.cutoverTask(task.ID); err != nil {
		return TopologyTask{}, err
	}
	rollback = false

	// Phase 5: RETIRE
	d.retireTask(task.ID)
	d.mu.RLock()
	final := *d.tasks[task.ID]
	d.mu.RUnlock()
	return final, nil
}

func (d *DynamicShardedIndex) setTaskPhase(taskID string, phase TopologyPhase) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if t, ok := d.tasks[taskID]; ok {
		t.Phase = phase
		t.UpdatedMS = time.Now().UnixMilli()
	}
}

func (d *DynamicShardedIndex) cutoverTask(taskID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return errors.New("dynamic sharded index closed")
	}
	t, ok := d.tasks[taskID]
	if !ok {
		return errors.New("unknown topology task")
	}
	sourceSet := make(map[IndexPartitionID]bool, len(t.Sources))
	for _, s := range t.Sources {
		sourceSet[s] = true
	}
	targetSet := make(map[IndexPartitionID]bool, len(t.Targets))
	for _, tgt := range t.Targets {
		targetSet[tgt] = true
	}

	next := d.routing.Clone()
	next.Version++
	for i := range next.Shards {
		if targetSet[next.Shards[i].ID] {
			next.Shards[i].State = ShardActive
		}
		if sourceSet[next.Shards[i].ID] {
			next.Shards[i].State = ShardDraining
			next.Shards[i].Children = nil
			next.Shards[i].TargetID = ""
		}
	}
	if err := next.validate(d.dimension); err != nil {
		return err
	}
	d.routing = next

	// Update global recordShard ownership pointers for migrated live records.
	for id, st := range d.records {
		if !st.deleted && sourceSet[st.shard] {
			for _, tgt := range t.Targets {
				if ms := d.shards[tgt]; ms != nil {
					ms.idx.mu.RLock()
					loc, exists := ms.idx.versions[id]
					ms.idx.mu.RUnlock()
					if exists && !loc.deleted && loc.revision == st.revision {
						st.shard = tgt
						d.records[id] = st
						break
					}
				}
			}
		}
	}

	t.Phase = PhaseCutover
	t.EpochEnd = next.Version
	t.UpdatedMS = time.Now().UnixMilli()
	return nil
}

func (d *DynamicShardedIndex) retireTask(taskID string) {
	d.setTaskPhase(taskID, PhaseRetire)
	if d.topoPolicy.DrainGracePeriod > 0 {
		time.Sleep(d.topoPolicy.DrainGracePeriod)
	}

	d.mu.Lock()
	t, ok := d.tasks[taskID]
	if !ok {
		d.mu.Unlock()
		return
	}
	sourceSet := make(map[IndexPartitionID]bool, len(t.Sources))
	for _, s := range t.Sources {
		sourceSet[s] = true
	}
	next := d.routing.Clone()
	var toClose []*managedShard
	for i := range next.Shards {
		if sourceSet[next.Shards[i].ID] {
			next.Shards[i].State = ShardRetired
		}
	}
	for _, s := range t.Sources {
		if ms := d.shards[s]; ms != nil {
			toClose = append(toClose, ms)
			delete(d.shards, s)
		}
	}
	d.routing = next
	t.Phase = PhaseDone
	t.UpdatedMS = time.Now().UnixMilli()
	if d.activeTasks > 0 {
		d.activeTasks--
	}
	d.mu.Unlock()

	// Wait only for in-flight reads that touched the retired source shard(s),
	// never blocking on active reads hitting the new target shards.
	for _, ms := range toClose {
		ms.inFlight.Wait()
		_ = ms.idx.Close()
	}
}

// AbortTask safely rolls back an in-flight Split or Merge before CUTOVER:
// restores source shard(s) to ShardActive and retires/closes backfilling targets.
func (d *DynamicShardedIndex) AbortTask(taskID string, cause error) error {
	d.mu.Lock()
	t, ok := d.tasks[taskID]
	if !ok {
		d.mu.Unlock()
		return errors.New("unknown topology task")
	}
	if t.Phase == PhaseCutover || t.Phase == PhaseRetire || t.Phase == PhaseDone {
		d.mu.Unlock()
		return errors.New("cannot abort task after cutover")
	}
	sourceSet := make(map[IndexPartitionID]bool, len(t.Sources))
	for _, s := range t.Sources {
		sourceSet[s] = true
	}
	targetSet := make(map[IndexPartitionID]bool, len(t.Targets))
	for _, tgt := range t.Targets {
		targetSet[tgt] = true
	}

	next := d.routing.Clone()
	next.Version++
	var toClose []*managedShard
	for i := range next.Shards {
		if sourceSet[next.Shards[i].ID] {
			next.Shards[i].State = ShardActive
			next.Shards[i].Children = nil
			next.Shards[i].TargetID = ""
		}
		if targetSet[next.Shards[i].ID] {
			next.Shards[i].State = ShardRetired
		}
	}
	for _, tgt := range t.Targets {
		if ms := d.shards[tgt]; ms != nil {
			toClose = append(toClose, ms)
			delete(d.shards, tgt)
		}
	}
	d.routing = next
	t.Phase = PhaseAborted
	if cause != nil {
		t.Error = cause.Error()
	}
	t.UpdatedMS = time.Now().UnixMilli()
	if d.activeTasks > 0 {
		d.activeTasks--
	}
	d.mu.Unlock()

	for _, ms := range toClose {
		ms.inFlight.Wait()
		_ = ms.idx.Close()
	}
	return nil
}

// AutoRebalanceTopology evaluates all active shards and triggers either an
// Online Split (when a shard exceeds MaxShardNodes) or an Online Merge (when a
// closest pair's combined live count <= MergeMaxNodes).
func (d *DynamicShardedIndex) AutoRebalanceTopology(ctx context.Context) (*TopologyTask, error) {
	counts := d.LiveCounts()
	routing := d.Routing()

	// 1. Prefer splitting hot shards exceeding MaxShardNodes.
	var hotID IndexPartitionID
	hotCount := d.topoPolicy.MaxShardNodes
	for _, s := range routing.Shards {
		if s.State != ShardActive {
			continue
		}
		if c := counts[s.ID]; c > hotCount {
			hotID = s.ID
			hotCount = c
		}
	}
	if hotID != "" {
		task, err := d.SplitShard(ctx, hotID)
		if err != nil {
			return nil, err
		}
		return &task, nil
	}

	// 2. Otherwise check if two adjacent cold shards qualify for merge.
	if d.topoPolicy.MergeMaxNodes > 0 {
		if a, b, mergedC, ok := SelectMergePair(routing, counts, d.topoPolicy.MergeMaxNodes); ok {
			task, err := d.MergeShards(ctx, a, b, mergedC)
			if err != nil {
				return nil, err
			}
			return &task, nil
		}
	}
	return nil, nil
}
