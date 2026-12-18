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
	DefaultNProbe      int           `json:"default_n_probe,omitempty"`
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
	idx        *SegmentedIndex
	inFlightMu sync.RWMutex
	writeMu    sync.RWMutex
	retired    atomic.Bool
}

func (m *managedShard) tryAcquireRead() bool {
	m.inFlightMu.RLock()
	if m.retired.Load() {
		m.inFlightMu.RUnlock()
		return false
	}
	return true
}

func (m *managedShard) releaseRead() {
	m.inFlightMu.RUnlock()
}

func (m *managedShard) drainAndClose() {
	m.retired.Store(true)
	m.inFlightMu.Lock()
	m.inFlightMu.Unlock()
	_ = m.idx.Close()
}

type shardView struct {
	routing   *ClusterRouting
	shards    map[IndexPartitionID]*managedShard
	queryable map[IndexPartitionID]*managedShard
	closed    bool
}

// DynamicShardedIndex manages a dynamic collection of SegmentedIndex shards
// governed by ClusterRouting v2, supporting zero-downtime 5-phase Online Split
// and Online Merge (PREPARE -> BACKFILL .vseg -> CATCHUP -> CUTOVER -> RETIRE)
// with Dual-Dispatch tail convergence and continuous MinVisible guarantees.
type DynamicShardedIndex struct {
	mu          sync.RWMutex
	recMu       sync.RWMutex
	view        atomic.Pointer[shardView]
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

func (d *DynamicShardedIndex) publishViewLocked() {
	shardsCopy := make(map[IndexPartitionID]*managedShard, len(d.shards))
	for id, ms := range d.shards {
		shardsCopy[id] = ms
	}
	queryable := make(map[IndexPartitionID]*managedShard, len(d.shards))
	if d.routing != nil {
		for _, s := range d.routing.Shards {
			if isQueryableShardState(s.State) {
				if ms := d.shards[s.ID]; ms != nil {
					queryable[s.ID] = ms
				}
			}
		}
	}
	d.view.Store(&shardView{
		routing:   d.routing,
		shards:    shardsCopy,
		queryable: queryable,
		closed:    d.closed,
	})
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

	d := &DynamicShardedIndex{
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
	}
	d.publishViewLocked()
	return d, nil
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
	d.publishViewLocked()
	d.mu.Unlock()

	for _, s := range shards {
		s.drainAndClose()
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
	d.recMu.RLock()
	defer d.recMu.RUnlock()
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
// any previous owner shard. C++ graph insertion runs outside the global topology
// and record locks so concurrent Search queries never stall behind writes.
func (d *DynamicShardedIndex) Apply(batch []Record) error {
	if err := validateBatch(batch, d.dimension); err != nil {
		return err
	}
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return errors.New("dynamic sharded index closed")
	}

	d.recMu.RLock()
	// Coalesce batch to highest revision strictly newer than global state.
	latest := make(map[string]Record, len(batch))
	prevStates := make(map[string]globalRecordState, len(batch))
	for _, r := range batch {
		cur := d.records[r.ID]
		if r.Revision > cur.revision && r.Revision > latest[r.ID].Revision {
			latest[r.ID] = r
			prevStates[r.ID] = cur
		}
	}
	d.recMu.RUnlock()
	if len(latest) == 0 {
		d.mu.RUnlock()
		return nil
	}

	type shardWrite struct {
		ms   *managedShard
		recs []Record
	}
	perShard := make(map[IndexPartitionID]*shardWrite, 2)
	addTarget := func(id IndexPartitionID, rec Record) {
		sw := perShard[id]
		if sw == nil {
			ms := d.shards[id]
			if ms == nil {
				return
			}
			sw = &shardWrite{ms: ms}
			perShard[id] = sw
		}
		sw.recs = append(sw.recs, rec)
	}

	newStates := make(map[string]globalRecordState, len(latest))
	for _, r := range latest {
		prev := prevStates[r.ID]
		if r.Deleted {
			tomb := Record{ID: r.ID, Revision: r.Revision, Deleted: true}
			for id := range d.shards {
				addTarget(id, tomb)
			}
			newStates[r.ID] = globalRecordState{revision: r.Revision, deleted: true}
			continue
		}
		targets := d.routing.WriteTargets(r.Vector)
		if len(targets) == 0 {
			d.mu.RUnlock()
			return errors.New("no write target in dynamic routing")
		}
		primary := targets[0]
		for _, tid := range targets {
			addTarget(tid, r)
		}
		// Targeted tombstone to old shard on cross-cluster move.
		if prev.revision > 0 && !prev.deleted && prev.shard != "" {
			moved := true
			for _, tid := range targets {
				if tid == prev.shard {
					moved = false
					break
				}
			}
			if moved {
				addTarget(prev.shard, Record{ID: r.ID, Revision: r.Revision, Deleted: true})
			}
		}
		newStates[r.ID] = globalRecordState{revision: r.Revision, deleted: false, shard: primary}
	}

	// Pin target shards before releasing d.mu so Retire/Close drains cleanly
	// and Split/Merge Catchup waits for any pre-prepare in-flight writes.
	pinned := make([]*managedShard, 0, len(perShard))
	for _, sw := range perShard {
		sw.ms.inFlightMu.RLock()
		sw.ms.writeMu.RLock()
		pinned = append(pinned, sw.ms)
	}
	d.mu.RUnlock()
	defer func() {
		for _, ms := range pinned {
			ms.writeMu.RUnlock()
			ms.inFlightMu.RUnlock()
		}
	}()

	for _, sw := range perShard {
		if err := sw.ms.idx.Apply(sw.recs); err != nil {
			return err
		}
	}

	// Publish global visibility state strictly AFTER index apply succeeds so
	// MinVisible never observes a revision before it is searchable.
	d.recMu.Lock()
	for id, st := range newStates {
		if st.revision > d.records[id].revision {
			d.records[id] = st
		}
	}
	d.recMu.Unlock()
	return nil
}

// Search fans out across queryable shards ordered by closest centroid (or caller's
// explicit IndexPartitions), enforces continuous MinVisible across topology cutovers,
// and deduplicates merged Top-K hits. Uses a lock-free atomic shardView snapshot
// on the hot path so reads never contend with d.mu.
func (d *DynamicShardedIndex) Search(q Search) ([]Hit, QueryStats, error) {
	if err := validateQuery(q, d.dimension); err != nil {
		return nil, QueryStats{}, err
	}
	if q.MinVisible != nil {
		d.recMu.RLock()
		visible := d.records[q.MinVisible.ID].revision >= q.MinVisible.Revision
		d.recMu.RUnlock()
		if !visible {
			return nil, QueryStats{}, ErrNotVisible
		}
	}

	var stackTargets [4]*managedShard
	var targetShards []*managedShard
	for {
		v := d.view.Load()
		if v == nil || v.closed {
			return nil, QueryStats{}, errors.New("dynamic sharded index closed")
		}
		targetShards = stackTargets[:0]
		raced := false
		if len(q.IndexPartitions) > 0 {
			for _, id := range q.IndexPartitions {
				ms := v.queryable[id]
				if ms == nil {
					for _, held := range targetShards {
						held.releaseRead()
					}
					return nil, QueryStats{}, ErrInvalidSearchPartitions
				}
				if !ms.tryAcquireRead() {
					raced = true
					break
				}
				targetShards = append(targetShards, ms)
			}
		} else {
			hasVec := len(q.VectorF32) > 0 || len(q.Vector) > 0
			var orderedIDs []IndexPartitionID
			if len(q.VectorF32) > 0 {
				orderedIDs = v.routing.QueryShardsF32(q.VectorF32)
			} else if len(q.Vector) > 0 {
				orderedIDs = v.routing.QueryShards(q.Vector)
			} else {
				orderedIDs = make([]IndexPartitionID, 0, len(v.queryable))
				for id := range v.queryable {
					orderedIDs = append(orderedIDs, id)
				}
			}
			nprobe := q.NProbe
			if nprobe <= 0 {
				nprobe = d.topoPolicy.DefaultNProbe
			}
			if !q.Exact && hasVec && nprobe > 0 && nprobe < len(orderedIDs) {
				orderedIDs = orderedIDs[:nprobe]
			}
			for _, id := range orderedIDs {
				if ms := v.shards[id]; ms != nil {
					if !ms.tryAcquireRead() {
						raced = true
						break
					}
					targetShards = append(targetShards, ms)
				}
			}
		}
		if !raced {
			break
		}
		for _, held := range targetShards {
			held.releaseRead()
		}
	}
	defer func() {
		for _, s := range targetShards {
			s.releaseRead()
		}
	}()

	subQ := q
	subQ.MinVisible = nil
	subQ.IndexPartitions = nil

	// Fast path: single target shard avoids bestByID map and goroutine fan-out.
	if len(targetShards) == 1 {
		hits, stats, err := targetShards[0].idx.SearchWithStats(subQ)
		if err != nil {
			return nil, stats, err
		}
		if stats.Plan == "" {
			stats.Plan = "exact"
		}
		if len(hits) == 0 {
			return hits, stats, nil
		}
		d.recMu.RLock()
		n := 0
		for _, h := range hits {
			st := d.records[h.ID]
			if st.deleted || h.Revision < st.revision {
				continue
			}
			hits[n] = h
			n++
		}
		d.recMu.RUnlock()
		return hits[:n], stats, nil
	}

	type shardRes struct {
		hits  []Hit
		stats QueryStats
		err   error
	}
	var stackRes [4]shardRes
	var results []shardRes
	if len(targetShards) <= len(stackRes) {
		results = stackRes[:len(targetShards)]
	} else {
		results = make([]shardRes, len(targetShards))
	}
	if len(targetShards) == 0 {
		return nil, QueryStats{Plan: "exact"}, nil
	}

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
	d.recMu.RLock()
	merged := make([]Hit, 0, len(bestByID))
	for _, h := range bestByID {
		st := d.records[h.ID]
		if st.deleted || h.Revision < st.revision {
			continue
		}
		merged = append(merged, h)
	}
	d.recMu.RUnlock()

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
	d.publishViewLocked()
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

	// Phase 3: CATCHUP — drain any pre-prepare in-flight writers on parent, then ensure
	// any late records on parent are reflected on children (idempotent by Revision).
	d.setTaskPhase(task.ID, PhaseCatchup)
	d.mu.RLock()
	parentMS := d.shards[parentID]
	d.mu.RUnlock()
	if parentMS != nil {
		parentMS.writeMu.Lock()
		parentMS.writeMu.Unlock()
	}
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
	d.publishViewLocked()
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

	// Phase 3: CATCHUP — drain any pre-prepare in-flight writers on source shards.
	d.setTaskPhase(task.ID, PhaseCatchup)
	d.mu.RLock()
	msA := d.shards[shardA]
	msB := d.shards[shardB]
	d.mu.RUnlock()
	if msA != nil {
		msA.writeMu.Lock()
		msA.writeMu.Unlock()
	}
	if msB != nil {
		msB.writeMu.Lock()
		msB.writeMu.Unlock()
	}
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
	d.publishViewLocked()

	// Update global recordShard ownership pointers for migrated live records.
	d.recMu.Lock()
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
	d.recMu.Unlock()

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
	d.publishViewLocked()
	t.Phase = PhaseDone
	t.UpdatedMS = time.Now().UnixMilli()
	if d.activeTasks > 0 {
		d.activeTasks--
	}
	d.mu.Unlock()

	// Wait only for in-flight reads/writes that touched the retired source shard(s),
	// never blocking on active reads hitting the new target shards.
	for _, ms := range toClose {
		ms.drainAndClose()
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
	d.publishViewLocked()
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
		ms.drainAndClose()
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
