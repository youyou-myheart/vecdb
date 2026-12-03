package vector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/google/uuid"
)

const (
	SegmentedCheckpointFormat = "vecdb-segmented-checkpoint-v1"
	maxSegmentObjectBytes     = int64(8) << 30 // 8 GiB per binary .vseg segment
)

// SegmentEntryMeta records Freeze, Seal, or Compact transitions in GraphEntry
// so replicas follow the exact same Growing->Sealed lifecycle deterministically.
type SegmentEntryMeta struct {
	FreezeID       uint64     `json:"freeze_id,omitempty"`
	SegmentID      uint64     `json:"segment_id,omitempty"`
	Segment        *Manifest  `json:"segment,omitempty"`
	DropSegmentIDs []uint64   `json:"drop_segment_ids,omitempty"`
	DropManifests  []Manifest `json:"drop_manifests,omitempty"`
}

type SealedSegmentRef struct {
	SegmentID  uint64   `json:"segment_id"`
	Manifest   Manifest `json:"manifest"`
	DeletedIDs []string `json:"deleted_ids,omitempty"`
}

// SegmentedCheckpoint persists references to immutable Sealed segments (zero
// re-upload!) alongside only the small Growing snapshot, optional Freezing
// snapshot, and tombstone revisions.
type SegmentedCheckpoint struct {
	Format     string             `json:"format"`
	Dimension  int                `json:"dimension"`
	Config     IndexConfig        `json:"config"`
	NextSegID  uint64             `json:"next_seg_id"`
	Sealed     []SealedSegmentRef `json:"sealed,omitempty"`
	FreezingID uint64             `json:"freezing_id,omitempty"`
	Freezing   *IndexSnapshot     `json:"freezing,omitempty"`
	Growing    IndexSnapshot      `json:"growing"`
	Tombstones []Record           `json:"tombstones,omitempty"`
}

// ExportCheckpoint builds an incremental SegmentedCheckpoint without
// re-serializing or re-uploading immutable Sealed segments.
func (si *SegmentedIndex) ExportCheckpoint() (SegmentedCheckpoint, error) {
	si.mu.RLock()
	defer si.mu.RUnlock()
	if si.closed {
		return SegmentedCheckpoint{}, errors.New("segmented index closed")
	}
	growingSnap, err := si.growing.ExportState()
	if err != nil {
		return SegmentedCheckpoint{}, err
	}
	var freezingSnap *IndexSnapshot
	if si.freezing != nil {
		snap, err := si.freezing.ExportState()
		if err != nil {
			return SegmentedCheckpoint{}, err
		}
		freezingSnap = &snap
	}
	refs := make([]SealedSegmentRef, 0, len(si.sealed))
	for _, entry := range si.sealed {
		seg := entry.seg
		seg.mu.RLock()
		var deletedIDs []string
		for i, id := range seg.ids {
			if !seg.isLiveLabelLocked(uint64(i + 1)) {
				deletedIDs = append(deletedIDs, id)
			}
		}
		seg.mu.RUnlock()
		sort.Strings(deletedIDs)
		refs = append(refs, SealedSegmentRef{
			SegmentID:  seg.ID(),
			Manifest:   entry.manifest,
			DeletedIDs: deletedIDs,
		})
	}
	var tombstones []Record
	for id, loc := range si.versions {
		if loc.deleted {
			tombstones = append(tombstones, Record{ID: id, Revision: loc.revision, Deleted: true})
		}
	}
	sort.Slice(tombstones, func(a, b int) bool { return tombstones[a].ID < tombstones[b].ID })
	return SegmentedCheckpoint{
		Format:     SegmentedCheckpointFormat,
		Dimension:  si.dimension,
		Config:     si.config,
		NextSegID:  si.nextSegID,
		Sealed:     refs,
		FreezingID: si.freezingID,
		Freezing:   freezingSnap,
		Growing:    growingSnap,
		Tombstones: tombstones,
	}, nil
}

// RestoreSegmentedIndex reconstructs a SegmentedIndex from an incremental
// SegmentedCheckpoint by downloading each referenced .vseg segment into cache
// (mmap-mounted zero-copy), applying masked IDs, and restoring Growing/Freezing.
func RestoreSegmentedIndex(ctx context.Context, cp SegmentedCheckpoint, policy SegmentPolicy, cache *SegmentCache, fetchSegment func(context.Context, Manifest) ([]byte, error)) (*SegmentedIndex, error) {
	if cp.Format != SegmentedCheckpointFormat {
		return nil, errors.New("unsupported segmented checkpoint format")
	}
	si, err := NewSegmentedIndex(cp.Dimension, cp.Config, policy, cache)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = si.Close()
		}
	}()

	growing, err := RestoreHNSW(cp.Growing)
	if err != nil {
		return nil, err
	}
	si.growing.graph.Close()
	si.growing = growing
	si.nextSegID = cp.NextSegID

	if cp.Freezing != nil {
		freezing, err := RestoreHNSW(*cp.Freezing)
		if err != nil {
			return nil, err
		}
		si.freezing = freezing
		si.freezingID = cp.FreezingID
	}

	// Mount every immutable Sealed segment and apply its persisted delete masks.
	for _, ref := range cp.Sealed {
		data, err := fetchSegment(ctx, ref.Manifest)
		if err != nil {
			return nil, err
		}
		if err := si.MountSealed(ref.SegmentID, ref.Manifest, data); err != nil {
			return nil, err
		}
		if entry := si.sealedByID[ref.SegmentID]; entry != nil {
			for _, delID := range ref.DeletedIDs {
				entry.seg.MaskID(delID)
				if loc, exists := si.versions[delID]; exists && loc.segID == ref.SegmentID {
					delete(si.versions, delID)
				}
			}
		}
	}

	// Re-index Freezing and Growing records so newer revisions override older segments.
	if si.freezing != nil {
		si.freezing.mu.RLock()
		for id, r := range si.freezing.records {
			if r.Revision > si.versions[id].revision {
				si.versions[id] = recordLocation{
					segID:    si.freezingID,
					label:    si.freezing.recordLabel[id],
					revision: r.Revision,
					deleted:  r.Deleted,
				}
			}
		}
		si.freezing.mu.RUnlock()
	}
	si.growing.mu.RLock()
	for id, r := range si.growing.records {
		if r.Revision > si.versions[id].revision {
			si.versions[id] = recordLocation{
				segID:    0,
				label:    si.growing.recordLabel[id],
				revision: r.Revision,
				deleted:  r.Deleted,
			}
		}
	}
	si.growing.mu.RUnlock()

	for _, t := range cp.Tombstones {
		if t.Revision >= si.versions[t.ID].revision {
			si.maskOldLocationLocked(t.ID, si.versions[t.ID])
			si.versions[t.ID] = recordLocation{segID: 0, revision: t.Revision, deleted: true}
		}
	}

	ok = true
	return si, nil
}

// CompactionPlan describes a set of Sealed segments selected for LSM merge.
type CompactionPlan struct {
	DropSegmentIDs []uint64
	NewSegmentID   uint64
}

// NeedsCompaction reports whether sealed segment count exceeds MaxSealedSegments
// or any sealed segment has fallen below CompactLiveRatio live density.
func (si *SegmentedIndex) NeedsCompaction() bool {
	return len(si.PlanCompaction().DropSegmentIDs) > 0
}

// PlanCompaction selects sealed segments to compact:
//   - Any segment with live/total < CompactLiveRatio (dead-node reclamation), or
//   - When len(sealed) > MaxSealedSegments, the oldest excess segments (+1) to merge.
func (si *SegmentedIndex) PlanCompaction() CompactionPlan {
	si.mu.RLock()
	defer si.mu.RUnlock()
	if si.closed || len(si.sealed) == 0 {
		return CompactionPlan{}
	}
	selected := map[uint64]bool{}
	for _, entry := range si.sealed {
		total := entry.seg.TotalNodes()
		live := entry.seg.LiveNodes()
		if total > 0 && float64(live)/float64(total) < si.policy.CompactLiveRatio {
			selected[entry.seg.ID()] = true
		}
	}
	if len(si.sealed) > si.policy.MaxSealedSegments {
		mergeCount := len(si.sealed) - si.policy.MaxSealedSegments + 1
		if mergeCount < 2 && len(si.sealed) >= 2 {
			mergeCount = 2
		}
		for i := 0; i < mergeCount && i < len(si.sealed); i++ {
			selected[si.sealed[i].seg.ID()] = true
		}
	}
	if len(selected) == 0 {
		return CompactionPlan{}
	}
	ids := make([]uint64, 0, len(selected))
	for id := range selected {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	return CompactionPlan{
		DropSegmentIDs: ids,
		NewSegmentID:   si.nextSegID + 1,
	}
}

// BuildCompaction reads live records from the planned immutable segments
// lock-free and encodes a single deduplicated .vseg binary payload.
// If all records in the selected segments are dead, returns (nil, nil).
func (si *SegmentedIndex) BuildCompaction(ctx context.Context, plan CompactionPlan) ([]byte, error) {
	if len(plan.DropSegmentIDs) == 0 {
		return nil, nil
	}
	si.mu.RLock()
	if si.closed {
		si.mu.RUnlock()
		return nil, errors.New("segmented index closed")
	}
	targets := make([]*SealedSegment, 0, len(plan.DropSegmentIDs))
	for _, id := range plan.DropSegmentIDs {
		entry, ok := si.sealedByID[id]
		if !ok {
			si.mu.RUnlock()
			return nil, fmt.Errorf("compaction segment %d not found", id)
		}
		targets = append(targets, entry.seg)
	}
	dim, cfg := si.dimension, si.config
	si.mu.RUnlock()

	var live []Record
	for _, seg := range targets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		recs, err := seg.LiveRecords()
		if err != nil {
			return nil, err
		}
		live = append(live, recs...)
	}
	if len(live) == 0 {
		return nil, nil
	}
	return BuildSealedSegmentBytes(plan.NewSegmentID, dim, cfg, live)
}

// ApplyCompaction atomically replaces dropIDs with the newly built segment (or
// drops them outright if data is nil because all records were dead), reconciles
// any concurrent deletes/updates, closes dropped mmap handles, and returns the
// retired object Manifests for GC via retireObject.
func (si *SegmentedIndex) ApplyCompaction(dropIDs []uint64, newSegID uint64, manifest Manifest, data []byte) ([]Manifest, error) {
	var newSeg *SealedSegment
	var cacheKey string
	if len(data) > 0 {
		var path string
		var err error
		cacheKey, path, err = si.cache.Put(data)
		if err != nil {
			return nil, err
		}
		newSeg, err = OpenSealedSegment(path, si.config)
		if err != nil {
			si.cache.Release(cacheKey)
			return nil, err
		}
		if newSeg.ID() != newSegID {
			_ = newSeg.Close()
			si.cache.Release(cacheKey)
			return nil, fmt.Errorf("compacted segment ID mismatch: header=%d want=%d", newSeg.ID(), newSegID)
		}
	}

	si.mu.Lock()
	defer si.mu.Unlock()
	if si.closed {
		if newSeg != nil {
			_ = newSeg.Close()
			si.cache.Release(cacheKey)
		}
		return nil, errors.New("segmented index closed")
	}

	dropSet := make(map[uint64]bool, len(dropIDs))
	for _, id := range dropIDs {
		dropSet[id] = true
	}

	if newSeg != nil {
		for i, id := range newSeg.ids {
			rev := newSeg.revs[i]
			lbl := uint64(i + 1)
			if cur, ok := si.versions[id]; ok {
				if cur.revision > rev || (cur.revision == rev && cur.deleted) {
					newSeg.MaskLabel(lbl)
					continue
				}
			}
			si.versions[id] = recordLocation{
				segID:    newSegID,
				label:    lbl,
				revision: rev,
				deleted:  false,
			}
		}
		if newSegID > si.nextSegID {
			si.nextSegID = newSegID
		}
	}

	var retired []Manifest
	kept := make([]*sealedEntry, 0, len(si.sealed)+1)
	for _, entry := range si.sealed {
		if dropSet[entry.seg.ID()] {
			if entry.manifest.Key != "" {
				retired = append(retired, entry.manifest)
			}
			delete(si.sealedByID, entry.seg.ID())
			_ = entry.seg.Close()
			si.cache.Release(entry.cacheKey)
			continue
		}
		kept = append(kept, entry)
	}
	if newSeg != nil {
		entry := &sealedEntry{seg: newSeg, cacheKey: cacheKey, manifest: manifest}
		kept = append(kept, entry)
		si.sealedByID[newSegID] = entry
	}
	sort.Slice(kept, func(a, b int) bool { return kept[a].seg.ID() < kept[b].seg.ID() })
	si.sealed = kept
	si.epoch++
	return retired, nil
}

// CompactNow executes PlanCompaction -> BuildCompaction -> ApplyCompaction in one call.
func (si *SegmentedIndex) CompactNow(ctx context.Context) (CompactionPlan, []Manifest, error) {
	plan := si.PlanCompaction()
	if len(plan.DropSegmentIDs) == 0 {
		return plan, nil, nil
	}
	data, err := si.BuildCompaction(ctx, plan)
	if err != nil {
		return plan, nil, err
	}
	var m Manifest
	if len(data) > 0 {
		sum := sha256.Sum256(data)
		m = Manifest{Format: SegmentFormatV1, Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:])}
	}
	retired, err := si.ApplyCompaction(plan.DropSegmentIDs, plan.NewSegmentID, m, data)
	return plan, retired, err
}

// SaveSegment uploads a binary .vseg payload to object storage without the 512 MiB
// JSON/Base64 overhead (supports segments up to maxSegmentObjectBytes).
func (o *Objects) SaveSegment(ctx context.Context, namespace string, dimension int, data []byte, before func(Manifest) error) (Manifest, error) {
	if int64(len(data)) > maxSegmentObjectBytes {
		return Manifest{}, errors.New("segment exceeds maximum binary size")
	}
	id := uuid.NewString()
	sum := sha256.Sum256(data)
	m := Manifest{
		Generation: id,
		Key:        namespace + "segments/" + id + ".vseg",
		SHA256:     hex.EncodeToString(sum[:]),
		Size:       int64(len(data)),
		Dimension:  dimension,
		Format:     SegmentFormatV1,
	}
	if before != nil {
		if err := before(m); err != nil {
			return Manifest{}, err
		}
	}
	if err := o.Client.Put(ctx, o.Bucket, m.Key, data); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// DownloadSegmentToFile streams a .vseg object directly to disk while verifying
// size and SHA-256 incrementally (zero Go heap buffering of large segments).
func (o *Objects) DownloadSegmentToFile(ctx context.Context, m Manifest, dstPath string) error {
	if m.Format != SegmentFormatV1 || m.Size <= 0 || m.Size > maxSegmentObjectBytes {
		return errors.New("invalid segment manifest")
	}
	rc, err := o.Client.Get(ctx, o.Bucket, m.Key)
	if err != nil {
		return err
	}
	defer rc.Close()
	tmp := dstPath + ".dl"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(f, h), io.LimitReader(rc, m.Size+1))
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmp)
		return copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return closeErr
	}
	if n != m.Size || hex.EncodeToString(h.Sum(nil)) != m.SHA256 {
		_ = os.Remove(tmp)
		return errors.New("segment download checksum mismatch")
	}
	if err := os.Rename(tmp, dstPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
