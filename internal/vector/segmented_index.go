package vector

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// SegmentPolicy controls Growing-to-Sealed freezing and LSM-style Compaction.
type SegmentPolicy struct {
	MaxGrowingNodes   int     `json:"max_growing_nodes"`
	SealStaleRatio    float64 `json:"seal_stale_ratio"`
	MaxSealedSegments int     `json:"max_sealed_segments"`
	CompactLiveRatio  float64 `json:"compact_live_ratio"`
}

func DefaultSegmentPolicy() SegmentPolicy {
	return SegmentPolicy{
		MaxGrowingNodes:   50000,
		SealStaleRatio:    0.30,
		MaxSealedSegments: 8,
		CompactLiveRatio:  0.50,
	}
}

type recordLocation struct {
	segID    uint64 // 0 = growing; >0 = freezing or sealed segment ID
	label    uint64
	revision uint64
	deleted  bool
}

type sealedEntry struct {
	seg      *SealedSegment
	cacheKey string
	manifest Manifest
}

// SegmentedIndex layers a hot mutable Growing HNSW (preserving deterministic
// patch replication for millisecond follower reads) over immutable zero-copy
// mmap SealedSegments. A global version table guarantees each live record ID is
// visible in at most one segment via O(1) bitset masking.
type SegmentedIndex struct {
	mu             sync.RWMutex
	closed         bool
	dimension      int
	config         IndexConfig
	policy         SegmentPolicy
	exactThreshold int
	cache          *SegmentCache
	ownsCache      bool

	versions   map[string]recordLocation
	growing    *HNSWIndex
	freezing   *HNSWIndex
	freezingID uint64
	sealed     []*sealedEntry
	sealedByID map[uint64]*sealedEntry
	nextSegID  uint64
	epoch      uint64
}

func NewSegmentedIndex(dim int, cfg IndexConfig, policy SegmentPolicy, cache *SegmentCache) (*SegmentedIndex, error) {
	if policy.MaxGrowingNodes <= 0 {
		policy.MaxGrowingNodes = DefaultSegmentPolicy().MaxGrowingNodes
	}
	if policy.SealStaleRatio <= 0 || policy.SealStaleRatio >= 1 {
		policy.SealStaleRatio = DefaultSegmentPolicy().SealStaleRatio
	}
	if policy.MaxSealedSegments <= 0 {
		policy.MaxSealedSegments = DefaultSegmentPolicy().MaxSealedSegments
	}
	if policy.CompactLiveRatio <= 0 || policy.CompactLiveRatio >= 1 {
		policy.CompactLiveRatio = DefaultSegmentPolicy().CompactLiveRatio
	}
	growing, err := NewHNSWIndex(dim, cfg)
	if err != nil {
		return nil, err
	}
	ownsCache := false
	if cache == nil {
		cache, err = NewSegmentCache("")
		if err != nil {
			growing.graph.Close()
			return nil, err
		}
		ownsCache = true
	}
	return &SegmentedIndex{
		dimension:      dim,
		config:         cfg,
		policy:         policy,
		exactThreshold: cfg.ExactThreshold,
		cache:          cache,
		ownsCache:      ownsCache,
		versions:       map[string]recordLocation{},
		growing:        growing,
		sealedByID:     map[uint64]*sealedEntry{},
	}, nil
}

func (si *SegmentedIndex) Close() error {
	si.mu.Lock()
	defer si.mu.Unlock()
	if si.closed {
		return nil
	}
	si.closed = true
	if si.growing != nil {
		si.growing.graph.Close()
		si.growing = nil
	}
	if si.freezing != nil {
		si.freezing.graph.Close()
		si.freezing = nil
	}
	for _, entry := range si.sealed {
		_ = entry.seg.Close()
		si.cache.Release(entry.cacheKey)
	}
	si.sealed = nil
	si.sealedByID = nil
	if si.ownsCache && si.cache != nil {
		return si.cache.Close()
	}
	return nil
}

func (si *SegmentedIndex) maskOldLocationLocked(id string, old recordLocation) {
	if old.revision == 0 || old.deleted || old.segID == 0 {
		return
	}
	if si.freezing != nil && old.segID == si.freezingID {
		si.freezing.mu.Lock()
		si.freezing.clearLiveLabelLocked(id)
		if r, ok := si.freezing.records[id]; ok {
			si.freezing.postings.remove(r)
			if !r.Deleted {
				si.freezing.live--
			}
			r.Deleted = true
			r.Vector = nil
			si.freezing.records[id] = r
		}
		si.freezing.mu.Unlock()
		return
	}
	if entry, ok := si.sealedByID[old.segID]; ok {
		entry.seg.MaskID(id)
	}
}

// Apply writes a batch into the hot Growing segment and masks shadowed versions
// in any Freezing or Sealed segments in O(batch).
func (si *SegmentedIndex) Apply(batch []Record) error {
	if err := validateBatch(batch, si.dimension); err != nil {
		return err
	}
	si.mu.Lock()
	defer si.mu.Unlock()
	if si.closed {
		return errors.New("segmented index closed")
	}
	// Filter to records strictly newer than the global version table.
	latest := make(map[string]Record, len(batch))
	for _, r := range batch {
		if r.Revision > si.versions[r.ID].revision && r.Revision > latest[r.ID].Revision {
			latest[r.ID] = r
		}
	}
	if len(latest) == 0 {
		return nil
	}
	filtered := make([]Record, 0, len(latest))
	for _, r := range latest {
		filtered = append(filtered, r)
	}
	if err := si.growing.Apply(filtered); err != nil {
		return err
	}
	si.growing.mu.RLock()
	for _, r := range filtered {
		old := si.versions[r.ID]
		si.maskOldLocationLocked(r.ID, old)
		lbl := si.growing.recordLabel[r.ID]
		si.versions[r.ID] = recordLocation{
			segID:    0,
			label:    lbl,
			revision: r.Revision,
			deleted:  r.Deleted,
		}
	}
	si.growing.mu.RUnlock()
	si.epoch++
	return nil
}

// GenerateDelta produces a deterministic reversible HNSW patch against the hot
// Growing segment for millisecond follower replication.
func (si *SegmentedIndex) GenerateDelta(batch []Record) (GraphDelta, error) {
	si.mu.RLock()
	defer si.mu.RUnlock()
	if si.closed {
		return GraphDelta{}, errors.New("segmented index closed")
	}
	// Coalesce against global versions so older revisions already sealed are skipped.
	filtered := make([]Record, 0, len(batch))
	for _, r := range batch {
		if r.Revision > si.versions[r.ID].revision {
			filtered = append(filtered, r)
		}
	}
	return si.growing.GenerateDelta(filtered)
}

func (si *SegmentedIndex) PrepareDelta(d GraphDelta) error {
	si.mu.RLock()
	defer si.mu.RUnlock()
	if si.closed {
		return errors.New("segmented index closed")
	}
	return si.growing.PrepareDelta(d)
}

// ApplyDelta applies a replicated Growing patch and updates cross-segment masks.
func (si *SegmentedIndex) ApplyDelta(d GraphDelta, reverse bool) error {
	si.mu.Lock()
	defer si.mu.Unlock()
	if si.closed {
		return errors.New("segmented index closed")
	}
	if err := si.growing.ApplyDelta(d, reverse); err != nil {
		return err
	}
	if !reverse {
		si.growing.mu.RLock()
		for _, ch := range d.Records {
			r := ch.After
			if r.Revision > si.versions[r.ID].revision {
				si.maskOldLocationLocked(r.ID, si.versions[r.ID])
				si.versions[r.ID] = recordLocation{
					segID:    0,
					label:    si.growing.recordLabel[r.ID],
					revision: r.Revision,
					deleted:  r.Deleted,
				}
			}
		}
		si.growing.mu.RUnlock()
	}
	si.epoch++
	return nil
}

// NeedsSeal reports whether Growing has reached its size or staleness threshold
// and no Seal is currently in flight.
func (si *SegmentedIndex) NeedsSeal() bool {
	si.mu.RLock()
	defer si.mu.RUnlock()
	if si.closed || si.freezing != nil {
		return false
	}
	stats := si.growing.Stats()
	if stats.GraphNodes == 0 {
		return false
	}
	if stats.GraphNodes >= si.policy.MaxGrowingNodes {
		return true
	}
	if stats.GraphNodes >= 256 && float64(stats.StaleNodes)/float64(stats.GraphNodes) >= si.policy.SealStaleRatio {
		return true
	}
	return false
}

// Freeze atomically rotates the hot Growing segment into the read-only Freezing
// slot and opens a fresh empty Growing segment so incoming writes never block
// while the immutable .vseg file is built and uploaded in the background.
func (si *SegmentedIndex) Freeze() (uint64, []Record, error) {
	si.mu.Lock()
	defer si.mu.Unlock()
	if si.closed {
		return 0, nil, errors.New("segmented index closed")
	}
	if si.freezing != nil {
		return 0, nil, ErrConflict
	}
	fresh, err := NewHNSWIndex(si.dimension, si.config)
	if err != nil {
		return 0, nil, err
	}
	fresh.exactThreshold = si.exactThreshold

	si.nextSegID++
	freezeID := si.nextSegID

	// Materialize live records of the freezing segment before handing it off.
	si.growing.mu.RLock()
	allRecs, snapErr := si.growing.snapshotRecordsLocked()
	si.growing.mu.RUnlock()
	if snapErr != nil {
		fresh.graph.Close()
		return 0, nil, snapErr
	}
	liveRecs := make([]Record, 0, len(allRecs))
	for _, r := range allRecs {
		if !r.Deleted {
			liveRecs = append(liveRecs, r)
		}
	}

	si.freezing = si.growing
	si.freezingID = freezeID
	si.growing = fresh

	for id, loc := range si.versions {
		if loc.segID == 0 {
			loc.segID = freezeID
			si.versions[id] = loc
		}
	}
	si.epoch++
	return freezeID, liveRecs, nil
}

// BuildSealed builds compact, deduplicated .vseg bytes completely lock-free.
func (si *SegmentedIndex) BuildSealed(ctx context.Context, segID uint64, liveRecords []Record) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return BuildSealedSegmentBytes(segID, si.dimension, si.config, liveRecords)
}

// MountSealed loads a .vseg payload via zero-copy mmap, reconciles any newer
// writes/deletes that arrived in Growing while Freezing was sealing, drops the
// Freezing segment, and publishes the immutable SealedSegment.
// Both Leader (after uploading .vseg) and Follower (on receiving Kind="seal")
// call MountSealed.
func (si *SegmentedIndex) MountSealed(segID uint64, manifest Manifest, data []byte) error {
	cacheKey, path, err := si.cache.Put(data)
	if err != nil {
		return err
	}
	seg, err := OpenSealedSegment(path, si.config)
	if err != nil {
		si.cache.Release(cacheKey)
		return err
	}
	if seg.ID() != segID {
		_ = seg.Close()
		si.cache.Release(cacheKey)
		return fmt.Errorf("segment ID mismatch: header=%d want=%d", seg.ID(), segID)
	}

	si.mu.Lock()
	defer si.mu.Unlock()
	if si.closed {
		_ = seg.Close()
		si.cache.Release(cacheKey)
		return errors.New("segmented index closed")
	}
	if _, exists := si.sealedByID[segID]; exists {
		_ = seg.Close()
		si.cache.Release(cacheKey)
		return nil
	}

	// Reconcile against any newer writes/deletes that landed while sealing.
	for i, id := range seg.ids {
		rev := seg.revs[i]
		lbl := uint64(i + 1)
		if cur, ok := si.versions[id]; ok {
			if cur.revision > rev || (cur.revision == rev && cur.deleted) {
				seg.MaskLabel(lbl)
				continue
			}
			// If this record lived in another older sealed segment, mask it there.
			if cur.segID != 0 && cur.segID != segID && cur.segID != si.freezingID {
				si.maskOldLocationLocked(id, cur)
			}
		}
		si.versions[id] = recordLocation{
			segID:    segID,
			label:    lbl,
			revision: rev,
			deleted:  false,
		}
	}

	entry := &sealedEntry{seg: seg, cacheKey: cacheKey, manifest: manifest}
	si.sealed = append(si.sealed, entry)
	sort.Slice(si.sealed, func(a, b int) bool { return si.sealed[a].seg.ID() < si.sealed[b].seg.ID() })
	si.sealedByID[segID] = entry
	if segID > si.nextSegID {
		si.nextSegID = segID
	}

	if si.freezing != nil && si.freezingID == segID {
		si.freezing.graph.Close()
		si.freezing = nil
		si.freezingID = 0
	}
	si.epoch++
	return nil
}

// SealNow is a convenience helper executing Freeze -> BuildSealed -> MountSealed.
func (si *SegmentedIndex) SealNow(ctx context.Context) (uint64, []byte, error) {
	segID, liveRecs, err := si.Freeze()
	if err != nil {
		return 0, nil, err
	}
	data, err := si.BuildSealed(ctx, segID, liveRecs)
	if err != nil {
		return 0, nil, err
	}
	if err := si.MountSealed(segID, Manifest{Format: SegmentFormatV1, Size: int64(len(data))}, data); err != nil {
		return 0, nil, err
	}
	return segID, data, nil
}

// Search queries Growing, Freezing (if any), and all Sealed segments and merges
// exact/ANN top-K results. MinVisible is verified once against the unified
// version registry.
func (si *SegmentedIndex) Search(q Search) ([]Hit, error) {
	hits, _, err := si.SearchWithStats(q)
	return hits, err
}

func (si *SegmentedIndex) SearchWithStats(q Search) ([]Hit, QueryStats, error) {
	if err := validateQuery(q, si.dimension); err != nil {
		return nil, QueryStats{}, err
	}
	if q.EFSearch < 0 || q.EFSearch > 4096 {
		return nil, QueryStats{}, errors.New("ef_search must be 0..4096")
	}

	si.mu.RLock()
	defer si.mu.RUnlock()
	if si.closed {
		return nil, QueryStats{}, errors.New("segmented index closed")
	}
	if q.MinVisible != nil {
		if si.versions[q.MinVisible.ID].revision < q.MinVisible.Revision {
			return nil, QueryStats{}, ErrNotVisible
		}
	}

	// Sub-queries must not re-check MinVisible on individual segments because the
	// record may reside in a different segment than the query hits.
	subQ := q
	subQ.MinVisible = nil

	growingLive := 0
	if si.growing != nil {
		growingLive = si.growing.Stats().Live
	}
	freezingLive := 0
	if si.freezing != nil {
		freezingLive = si.freezing.Stats().Live
	}

	// Single-segment fast paths: skip task closures, payloadByID map, and
	// redundant topK re-merge when only one segment holds live vectors.
	if freezingLive == 0 {
		if len(si.sealed) == 0 {
			if growingLive == 0 {
				return []Hit{}, QueryStats{Plan: "exact"}, nil
			}
			return si.growing.SearchWithStats(subQ)
		}
		if growingLive == 0 && len(si.sealed) == 1 {
			if si.sealed[0].seg.LiveNodes() == 0 {
				return []Hit{}, QueryStats{Plan: "exact"}, nil
			}
			return si.sealed[0].seg.Search(subQ, si.exactThreshold)
		}
	}

	var total QueryStats
	merged := make(topK, 0, q.K)
	payloadByID := make(map[string]map[string]string, q.K*2)

	absorb := func(hits []Hit, st QueryStats) {
		total.DistanceComputations += st.DistanceComputations
		total.Candidates += st.Candidates
		if st.Fallback {
			total.Fallback = true
		}
		if total.Plan == "" {
			total.Plan = st.Plan
		} else if st.Plan == "hnsw" && total.Plan == "exact" {
			total.Plan = "hnsw"
		}
		for _, h := range hits {
			loc := si.versions[h.ID]
			if loc.deleted || loc.revision != h.Revision {
				continue
			}
			merged.offer(candidate{id: h.ID, revision: h.Revision, distance: h.Distance}, q.K)
			payloadByID[h.ID] = h.Payload
		}
	}

	type segResult struct {
		hits  []Hit
		stats QueryStats
		err   error
	}
	type segTask func() ([]Hit, QueryStats, error)
	tasks := make([]segTask, 0, len(si.sealed)+2)
	if growingLive > 0 {
		g := si.growing
		tasks = append(tasks, func() ([]Hit, QueryStats, error) { return g.SearchWithStats(subQ) })
	}
	if freezingLive > 0 {
		f := si.freezing
		tasks = append(tasks, func() ([]Hit, QueryStats, error) { return f.SearchWithStats(subQ) })
	}
	for _, entry := range si.sealed {
		if entry.seg.LiveNodes() == 0 {
			continue
		}
		seg := entry.seg
		tasks = append(tasks, func() ([]Hit, QueryStats, error) { return seg.Search(subQ, si.exactThreshold) })
	}

	results := make([]segResult, len(tasks))
	if len(tasks) <= 1 {
		for i, fn := range tasks {
			results[i].hits, results[i].stats, results[i].err = fn()
		}
	} else {
		var wg sync.WaitGroup
		wg.Add(len(tasks) - 1)
		for i := 1; i < len(tasks); i++ {
			go func(idx int, fn segTask) {
				defer wg.Done()
				results[idx].hits, results[idx].stats, results[idx].err = fn()
			}(i, tasks[i])
		}
		// Run task 0 on the caller goroutine to save one goroutine spawn.
		results[0].hits, results[0].stats, results[0].err = tasks[0]()
		wg.Wait()
	}
	for _, res := range results {
		if res.err != nil {
			return nil, total, res.err
		}
		absorb(res.hits, res.stats)
	}

	sort.Slice(merged, func(a, b int) bool { return better(merged[a], merged[b]) })
	out := make([]Hit, len(merged))
	for j, c := range merged {
		out[j] = Hit{ID: c.id, Revision: c.revision, Distance: c.distance, Payload: payloadByID[c.id]}
	}
	if total.Plan == "" {
		total.Plan = "exact"
	}
	return out, total, nil
}

type SegmentedStats struct {
	Live           int `json:"live"`
	GrowingLive    int `json:"growing_live"`
	GrowingNodes   int `json:"growing_nodes"`
	FreezingLive   int `json:"freezing_live"`
	SealedSegments int `json:"sealed_segments"`
	SealedLive     int `json:"sealed_live"`
	SealedTotal    int `json:"sealed_total"`
}

func (si *SegmentedIndex) Stats() SegmentedStats {
	si.mu.RLock()
	defer si.mu.RUnlock()
	var st SegmentedStats
	if si.growing != nil {
		gs := si.growing.Stats()
		st.GrowingLive = gs.Live
		st.GrowingNodes = gs.GraphNodes
	}
	if si.freezing != nil {
		st.FreezingLive = si.freezing.Stats().Live
	}
	st.SealedSegments = len(si.sealed)
	for _, e := range si.sealed {
		st.SealedLive += e.seg.LiveNodes()
		st.SealedTotal += e.seg.TotalNodes()
	}
	st.Live = st.GrowingLive + st.FreezingLive + st.SealedLive
	return st
}

// Snapshot returns all live and tombstone records across Growing, Freezing, and Sealed segments.
func (si *SegmentedIndex) Snapshot() ([]Record, error) {
	si.mu.RLock()
	defer si.mu.RUnlock()
	if si.closed {
		return nil, errors.New("segmented index closed")
	}
	byID := make(map[string]Record, len(si.versions))
	for id, loc := range si.versions {
		if loc.deleted {
			byID[id] = Record{ID: id, Revision: loc.revision, Deleted: true}
		}
	}
	if si.growing != nil {
		for _, r := range si.growing.Snapshot() {
			if !r.Deleted && si.versions[r.ID].segID == 0 && si.versions[r.ID].revision == r.Revision {
				byID[r.ID] = r
			}
		}
	}
	if si.freezing != nil {
		for _, r := range si.freezing.Snapshot() {
			if !r.Deleted && si.versions[r.ID].segID == si.freezingID && si.versions[r.ID].revision == r.Revision {
				byID[r.ID] = r
			}
		}
	}
	for _, e := range si.sealed {
		recs, err := e.seg.LiveRecords()
		if err != nil {
			return nil, err
		}
		for _, r := range recs {
			if loc := si.versions[r.ID]; !loc.deleted && loc.segID == e.seg.ID() && loc.revision == r.Revision {
				byID[r.ID] = r
			}
		}
	}
	out := make([]Record, 0, len(byID))
	for _, r := range byID {
		out = append(out, r)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out, nil
}
