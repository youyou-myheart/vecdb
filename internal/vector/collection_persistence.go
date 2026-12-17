package vector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	"github.com/google/uuid"
	tikverr "github.com/tikv/client-go/v2/error"
)

const DynamicIndexCheckpointFormat = "vecdb-dynamic-checkpoint-v1"

// DynamicRecordEntry captures global record revision/tombstone ownership across shards.
type DynamicRecordEntry struct {
	ID       string           `json:"id"`
	Revision uint64           `json:"revision"`
	Deleted  bool             `json:"deleted,omitempty"`
	Shard    IndexPartitionID `json:"shard,omitempty"`
}

// DynamicIndexCheckpoint persists the full multi-shard topology (ClusterRouting v2),
// per-shard incremental SegmentedCheckpoints (referencing immutable .vseg objects
// without re-uploading), and global record version/tombstone state.
type DynamicIndexCheckpoint struct {
	Format    string                                   `json:"format"`
	Dimension int                                      `json:"dimension"`
	Config    IndexConfig                              `json:"config"`
	Routing   *ClusterRouting                          `json:"routing"`
	Shards    map[IndexPartitionID]SegmentedCheckpoint `json:"shards"`
	Records   []DynamicRecordEntry                     `json:"records,omitempty"`
	CreatedMS int64                                    `json:"created_ms"`
}

// CollectionCheckpointMeta is stored in TiKV per collection and points to the
// durable DynamicIndexCheckpoint (in object storage when configured, or inline
// for repo-only deployments) plus the WAL LSN watermark already folded in.
type CollectionCheckpointMeta struct {
	CheckpointLSN uint64                  `json:"checkpoint_lsn"`
	Manifest      Manifest                `json:"manifest,omitempty"`
	Inline        *DynamicIndexCheckpoint `json:"inline,omitempty"`
	CreatedMS     int64                   `json:"created_ms"`
}

type collectionWALEntry struct {
	LSN       uint64 `json:"lsn"`
	Record    Record `json:"record"`
	RequestID string `json:"request_id"`
	Digest    string `json:"digest"`
	CreatedMS int64  `json:"created_ms"`
}

// ensureSegmentsUploaded uploads any locally sealed .vseg segments that do not
// yet have a remote object Manifest key, without holding the shard write lock
// during network I/O.
func (si *SegmentedIndex) ensureSegmentsUploaded(ctx context.Context, objects *Objects, namespace string) error {
	if objects == nil {
		return nil
	}
	type pendingUpload struct {
		segID uint64
		path  string
	}
	si.mu.RLock()
	if si.closed {
		si.mu.RUnlock()
		return errors.New("segmented index closed")
	}
	var todo []pendingUpload
	for _, entry := range si.sealed {
		if entry.manifest.Key == "" {
			todo = append(todo, pendingUpload{segID: entry.seg.ID(), path: entry.seg.Path()})
		}
	}
	dim := si.dimension
	si.mu.RUnlock()

	for _, item := range todo {
		raw, err := os.ReadFile(item.path)
		if err != nil {
			return err
		}
		m, err := objects.SaveSegment(ctx, namespace, dim, raw, nil)
		if err != nil {
			return err
		}
		si.mu.Lock()
		if entry, ok := si.sealedByID[item.segID]; ok && entry.manifest.Key == "" {
			entry.manifest = m
		}
		si.mu.Unlock()
	}
	return nil
}

// loadSegmentBytes downloads a .vseg segment from Objects while verifying size & SHA-256.
func (o *Objects) loadSegmentBytes(ctx context.Context, m Manifest) ([]byte, error) {
	if m.Format != SegmentFormatV1 || m.Size <= 0 || m.Size > maxSegmentObjectBytes {
		return nil, errors.New("invalid segment manifest")
	}
	rc, err := o.Client.Get(ctx, o.Bucket, m.Key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	data, err := io.ReadAll(io.LimitReader(rc, m.Size+1))
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if int64(len(data)) != m.Size || hex.EncodeToString(sum[:]) != m.SHA256 {
		return nil, errors.New("segment object checksum mismatch")
	}
	return data, nil
}

// ExportCheckpoint exports an incremental multi-shard checkpoint. Any locally
// sealed .vseg segments lacking a remote Manifest are uploaded to d.objects first.
func (d *DynamicShardedIndex) ExportCheckpoint(ctx context.Context) (DynamicIndexCheckpoint, error) {
	if err := ctx.Err(); err != nil {
		return DynamicIndexCheckpoint{}, err
	}
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return DynamicIndexCheckpoint{}, errors.New("dynamic sharded index closed")
	}
	shardRefs := make(map[IndexPartitionID]*SegmentedIndex, len(d.shards))
	for id, ms := range d.shards {
		shardRefs[id] = ms.idx
	}
	objects := d.objects
	ns := d.namespace
	d.mu.RUnlock()

	if objects != nil {
		for id, si := range shardRefs {
			if err := si.ensureSegmentsUploaded(ctx, objects, fmt.Sprintf("%s%s/", ns, id)); err != nil {
				return DynamicIndexCheckpoint{}, err
			}
		}
	}

	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return DynamicIndexCheckpoint{}, errors.New("dynamic sharded index closed")
	}
	routing := d.routing.Clone()
	shardsCP := make(map[IndexPartitionID]SegmentedCheckpoint, len(d.shards))
	for id, ms := range d.shards {
		scp, err := ms.idx.ExportCheckpoint()
		if err != nil {
			return DynamicIndexCheckpoint{}, err
		}
		shardsCP[id] = scp
	}
	d.recMu.RLock()
	recs := make([]DynamicRecordEntry, 0, len(d.records))
	for id, st := range d.records {
		recs = append(recs, DynamicRecordEntry{
			ID:       id,
			Revision: st.revision,
			Deleted:  st.deleted,
			Shard:    st.shard,
		})
	}
	d.recMu.RUnlock()
	sort.Slice(recs, func(a, b int) bool { return recs[a].ID < recs[b].ID })

	return DynamicIndexCheckpoint{
		Format:    DynamicIndexCheckpointFormat,
		Dimension: d.dimension,
		Config:    d.config,
		Routing:   routing,
		Shards:    shardsCP,
		Records:   recs,
		CreatedMS: time.Now().UnixMilli(),
	}, nil
}

// RestoreDynamicShardedIndex reconstructs a DynamicShardedIndex from a persisted
// DynamicIndexCheckpoint, zero-copy mmap-mounting all referenced .vseg segments.
func RestoreDynamicShardedIndex(
	ctx context.Context,
	cp DynamicIndexCheckpoint,
	segPolicy SegmentPolicy,
	topoPolicy SplitMergePolicy,
	cache *SegmentCache,
	objects *Objects,
	namespace string,
) (*DynamicShardedIndex, error) {
	if cp.Format != DynamicIndexCheckpointFormat {
		return nil, errors.New("unsupported dynamic index checkpoint format")
	}
	if cp.Routing == nil {
		return nil, errors.New("dynamic checkpoint missing routing")
	}
	if err := cp.Routing.validate(cp.Dimension); err != nil {
		return nil, err
	}
	if segPolicy.MaxGrowingNodes <= 0 {
		segPolicy = DefaultSegmentPolicy()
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
		topoPolicy.MaxConcurrentTasks = DefaultSplitMergePolicy().MaxConcurrentTasks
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

	fetchSeg := func(c context.Context, m Manifest) ([]byte, error) {
		if objects == nil {
			return nil, errors.New("object storage required to restore sealed segment")
		}
		return objects.loadSegmentBytes(c, m)
	}

	routing := cp.Routing.Clone()
	shards := make(map[IndexPartitionID]*managedShard, len(routing.Shards))
	cleanup := func() {
		for _, ms := range shards {
			_ = ms.idx.Close()
		}
		if ownsCache {
			_ = cache.Close()
		}
	}
	for _, s := range routing.Shards {
		scp, ok := cp.Shards[s.ID]
		if !ok {
			idx, err := NewSegmentedIndex(cp.Dimension, cp.Config, segPolicy, cache)
			if err != nil {
				cleanup()
				return nil, err
			}
			shards[s.ID] = &managedShard{idx: idx}
			continue
		}
		idx, err := RestoreSegmentedIndex(ctx, scp, segPolicy, cache, fetchSeg)
		if err != nil {
			cleanup()
			return nil, err
		}
		shards[s.ID] = &managedShard{idx: idx}
	}

	records := make(map[string]globalRecordState, len(cp.Records))
	for _, r := range cp.Records {
		records[r.ID] = globalRecordState{
			revision: r.Revision,
			deleted:  r.Deleted,
			shard:    r.Shard,
		}
	}

	d := &DynamicShardedIndex{
		dimension:  cp.Dimension,
		config:     cp.Config,
		segPolicy:  segPolicy,
		topoPolicy: topoPolicy,
		routing:    routing,
		shards:     shards,
		records:    records,
		tasks:      map[string]*TopologyTask{},
		cache:      cache,
		ownsCache:  ownsCache,
		objects:    objects,
		namespace:  namespace,
	}
	d.publishViewLocked()
	return d, nil
}

// SnapshotAllRecords materializes every live record across all active shards
// (used during cold-start recovery from a DynamicIndexCheckpoint).
func (d *DynamicShardedIndex) SnapshotAllRecords() ([]Record, error) {
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, errors.New("dynamic sharded index closed")
	}
	shards := make([]*SegmentedIndex, 0, len(d.shards))
	for _, ms := range d.shards {
		shards = append(shards, ms.idx)
	}
	d.mu.RUnlock()

	latest := make(map[string]Record)
	for _, si := range shards {
		recs, err := si.Snapshot()
		if err != nil {
			return nil, err
		}
		for _, r := range recs {
			if prev, ok := latest[r.ID]; !ok || r.Revision > prev.Revision {
				latest[r.ID] = r
			}
		}
	}
	d.recMu.RLock()
	out := make([]Record, 0, len(latest))
	for id, r := range latest {
		if st, ok := d.records[id]; ok {
			if st.deleted || r.Revision < st.revision {
				continue
			}
		}
		if !r.Deleted {
			out = append(out, r)
		}
	}
	d.recMu.RUnlock()
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out, nil
}

// --- CollectionManager KV/Object Persistence Helpers ---

func (m *CollectionManager) colPrefix(col Collection) string {
	return m.repo.Prefix + col.NamespacePrefix
}

func (m *CollectionManager) colWALKey(col Collection, lsn uint64) []byte {
	return []byte(fmt.Sprintf("%swal/%020d", m.colPrefix(col), lsn))
}

func (m *CollectionManager) colWALHeadKey(col Collection) []byte {
	return []byte(m.colPrefix(col) + "wal-head")
}

func (m *CollectionManager) colReceiptKey(col Collection, requestID string) []byte {
	return []byte(m.colPrefix(col) + "receipts/" + hex.EncodeToString([]byte(requestID)))
}

func (m *CollectionManager) colRoutingKey(col Collection) []byte {
	return []byte(m.colPrefix(col) + "routing")
}

func (m *CollectionManager) colCheckpointKey(col Collection) []byte {
	return []byte(m.colPrefix(col) + "checkpoint")
}

func (m *CollectionManager) persistRouting(ctx context.Context, col Collection, routing *ClusterRouting) error {
	if m.repo == nil || routing == nil {
		return nil
	}
	tx, err := m.repo.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := m.checkCollectionWritable(ctx, tx, col); err != nil {
		return err
	}
	if err := putJSON(tx, m.colRoutingKey(col), routing); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (m *CollectionManager) loadPersistedRouting(ctx context.Context, col Collection) (*ClusterRouting, error) {
	if m.repo == nil {
		return nil, nil
	}
	tx, err := m.repo.begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	raw, err := tx.Get(ctx, m.colRoutingKey(col))
	if tikverr.IsErrNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var r ClusterRouting
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (m *CollectionManager) persistMutationWAL(ctx context.Context, col Collection, lsn uint64, rec Record, requestID, digest string) error {
	return m.persistMutationWALBatch(ctx, col, []collectionWALEntry{{
		LSN:       lsn,
		Record:    rec,
		RequestID: requestID,
		Digest:    digest,
		CreatedMS: time.Now().UnixMilli(),
	}})
}

func (m *CollectionManager) persistMutationWALBatch(ctx context.Context, col Collection, entries []collectionWALEntry) error {
	if m.repo == nil || len(entries) == 0 {
		return nil
	}
	tx, err := m.repo.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := m.checkCollectionWritable(ctx, tx, col); err != nil {
		return err
	}
	// A restarted or second manager must never overwrite another writer's WAL
	// slot using its stale in-memory head. Unknown commits require recovery.
	var head uint64
	if raw, err := tx.Get(ctx, m.colWALHeadKey(col)); err == nil {
		if err = json.Unmarshal(raw, &head); err != nil {
			return err
		}
	} else if !tikverr.IsErrNotFound(err) {
		return err
	}
	if head+1 != entries[0].LSN {
		return ErrConflict
	}
	lastLSN := entries[len(entries)-1].LSN
	for _, entry := range entries {
		if err := putJSON(tx, m.colWALKey(col, entry.LSN), entry); err != nil {
			return err
		}
		if err := putJSON(tx, m.colReceiptKey(col, entry.RequestID), receipt{
			Digest:    entry.Digest,
			Record:    entry.Record,
			CreatedMS: entry.CreatedMS,
		}); err != nil {
			return err
		}
	}
	if err := putJSON(tx, m.colWALHeadKey(col), lastLSN); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Checkpoint exports a durable multi-shard checkpoint for a collection (uploading
// any sealed .vseg files and checkpoint metadata to object storage when configured,
// or storing inline in TiKV otherwise) and trims obsolete WAL entries <= CheckpointLSN.
func (m *CollectionManager) Checkpoint(ctx context.Context, tenantID, collectionName string) (CollectionCheckpointMeta, error) {
	if err := ctx.Err(); err != nil {
		return CollectionCheckpointMeta{}, err
	}
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return CollectionCheckpointMeta{}, err
	}
	rt.mu.Lock()
	cpLSN := rt.walLSN
	col := rt.meta
	rt.mu.Unlock()

	cp, err := rt.index.ExportCheckpoint(ctx)
	if err != nil {
		return CollectionCheckpointMeta{}, err
	}
	meta := CollectionCheckpointMeta{
		CheckpointLSN: cpLSN,
		CreatedMS:     time.Now().UnixMilli(),
	}
	if m.objects != nil {
		data, err := json.Marshal(cp)
		if err != nil {
			return CollectionCheckpointMeta{}, err
		}
		sum := sha256.Sum256(data)
		key := fmt.Sprintf("%scheckpoints/%s.json", col.NamespacePrefix, uuid.NewString())
		if err := m.objects.Client.Put(ctx, m.objects.Bucket, key, data); err != nil {
			return CollectionCheckpointMeta{}, err
		}
		meta.Manifest = Manifest{
			Generation: uuid.NewString(),
			Key:        key,
			SHA256:     hex.EncodeToString(sum[:]),
			Size:       int64(len(data)),
			Dimension:  col.Dimension,
			Format:     DynamicIndexCheckpointFormat,
		}
	} else {
		meta.Inline = &cp
	}

	if m.repo != nil {
		tx, err := m.repo.begin()
		if err != nil {
			return CollectionCheckpointMeta{}, err
		}
		defer tx.Rollback()
		if err := m.checkCollectionWritable(ctx, tx, col); err != nil {
			return CollectionCheckpointMeta{}, err
		}
		if raw, err := tx.Get(ctx, m.colCheckpointKey(col)); err == nil {
			var previous CollectionCheckpointMeta
			if err = json.Unmarshal(raw, &previous); err != nil {
				return CollectionCheckpointMeta{}, err
			}
			if previous.CheckpointLSN > cpLSN {
				return CollectionCheckpointMeta{}, ErrConflict
			}
		} else if !tikverr.IsErrNotFound(err) {
			return CollectionCheckpointMeta{}, err
		}
		if err := putJSON(tx, m.colCheckpointKey(col), meta); err != nil {
			return CollectionCheckpointMeta{}, err
		}
		if err := putJSON(tx, m.colRoutingKey(col), cp.Routing); err != nil {
			return CollectionCheckpointMeta{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return CollectionCheckpointMeta{}, err
		}
	}
	if m.repo != nil {
		if err := m.trimCheckpointWAL(ctx, col); err != nil {
			return meta, fmt.Errorf("checkpoint committed; WAL cleanup pending: %w", err)
		}
	}

	return meta, nil
}

// Load hydrates the Catalog, tenant rate/quota limiters, and every active
// Collection runtime (from its latest DynamicIndexCheckpoint + WAL suffix,
// zero-copy mmap-mounting all immutable .vseg segments) after a restart.
func (m *CollectionManager) Load(ctx context.Context) error {
	for attempt := 0; ; attempt++ {
		err := m.loadOnce(ctx)
		if !tikverr.IsErrWriteConflict(err) || attempt >= 16 {
			return err
		}
		timer := time.NewTimer(time.Duration(min(attempt+1, 10)*10) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (m *CollectionManager) loadOnce(ctx context.Context) error {
	if m.repo == nil {
		return nil
	}
	if err := m.catalog.Load(ctx); err != nil {
		return err
	}
	if err := m.resumeCollectionCleanup(ctx); err != nil {
		return err
	}
	tenants := m.catalog.ListTenants()
	for _, t := range tenants {
		m.limiter.Configure(t.ID, t.Quota)
		cols := m.catalog.ListCollections(t.ID)
		for _, col := range cols {
			if col.State == CollectionDropped {
				continue
			}
			m.mu.RLock()
			_, alreadyLoaded := m.runtimes[col.CollectionID]
			m.mu.RUnlock()
			if alreadyLoaded {
				continue
			}
			rt, err := m.recoverCollection(ctx, col)
			if err != nil {
				return fmt.Errorf("recover collection %s/%s: %w", t.ID, col.Name, err)
			}
			m.mu.Lock()
			if m.closed {
				m.mu.Unlock()
				_ = rt.index.Close()
				return errors.New("collection manager closed")
			}
			if _, exists := m.runtimes[col.CollectionID]; exists {
				m.mu.Unlock()
				_ = rt.index.Close()
				continue
			}
			m.runtimes[col.CollectionID] = rt
			m.mu.Unlock()
			if err := m.trimCheckpointWAL(ctx, col); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *CollectionManager) recoverCollection(ctx context.Context, col Collection) (*collectionRuntime, error) {
	tx, err := m.repo.begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// 1. Load checkpoint metadata (if any).
	var cpMeta *CollectionCheckpointMeta
	if raw, err := tx.Get(ctx, m.colCheckpointKey(col)); err == nil {
		var cm CollectionCheckpointMeta
		if err := json.Unmarshal(raw, &cm); err != nil {
			return nil, err
		}
		cpMeta = &cm
	} else if !tikverr.IsErrNotFound(err) {
		return nil, err
	}

	// 2. Load receipts persisted for idempotency.
	receipts := map[string]receipt{}
	recPrefix := m.colPrefix(col) + "receipts/"
	itRec, err := tx.Iter([]byte(recPrefix), []byte(m.colPrefix(col)+"receipts0"))
	if err != nil {
		return nil, err
	}
	for itRec.Valid() {
		keyHex := string(itRec.Key())[len(recPrefix):]
		reqBytes, decErr := hex.DecodeString(keyHex)
		if decErr == nil {
			var rc receipt
			if err := json.Unmarshal(itRec.Value(), &rc); err != nil {
				itRec.Close()
				return nil, err
			}
			receipts[string(reqBytes)] = rc
		}
		if err := itRec.Next(); err != nil {
			itRec.Close()
			return nil, err
		}
	}
	itRec.Close()

	// 3. Load WAL suffix after CheckpointLSN.
	var cpLSN uint64
	if cpMeta != nil {
		cpLSN = cpMeta.CheckpointLSN
	}
	var walEntries []collectionWALEntry
	walStart := []byte(fmt.Sprintf("%swal/%020d", m.colPrefix(col), cpLSN+1))
	walEnd := []byte(m.colPrefix(col) + "wal0")
	itWAL, err := tx.Iter(walStart, walEnd)
	if err != nil {
		return nil, err
	}
	for itWAL.Valid() {
		var we collectionWALEntry
		if err := json.Unmarshal(itWAL.Value(), &we); err != nil {
			itWAL.Close()
			return nil, err
		}
		walEntries = append(walEntries, we)
		if err := itWAL.Next(); err != nil {
			itWAL.Close()
			return nil, err
		}
	}
	itWAL.Close()

	var maxLSN uint64 = cpLSN
	if rawHead, err := tx.Get(ctx, m.colWALHeadKey(col)); err == nil {
		var h uint64
		if json.Unmarshal(rawHead, &h) == nil && h > maxLSN {
			maxLSN = h
		}
	} else if !tikverr.IsErrNotFound(err) {
		return nil, err
	}

	var savedRouting *ClusterRouting
	if rawR, err := tx.Get(ctx, m.colRoutingKey(col)); err == nil {
		var r ClusterRouting
		if err := json.Unmarshal(rawR, &r); err == nil {
			savedRouting = &r
		}
	} else if !tikverr.IsErrNotFound(err) {
		return nil, err
	}

	// 4. Restore DynamicShardedIndex from checkpoint or initial/saved routing.
	var idx *DynamicShardedIndex
	records := map[string]Record{}
	if cpMeta != nil {
		var dynCP *DynamicIndexCheckpoint
		if cpMeta.Manifest.Key != "" {
			if m.objects == nil {
				return nil, errors.New("object storage required to restore collection checkpoint")
			}
			rawCP, err := m.objects.loadBytes(ctx, cpMeta.Manifest)
			if err != nil {
				return nil, err
			}
			var decoded DynamicIndexCheckpoint
			if err := json.Unmarshal(rawCP, &decoded); err != nil {
				return nil, err
			}
			dynCP = &decoded
		} else if cpMeta.Inline != nil {
			dynCP = cpMeta.Inline
		}
		if dynCP != nil {
			idx, err = RestoreDynamicShardedIndex(ctx, *dynCP, col.SegmentPolicy, col.SplitMerge, m.cache, m.objects, col.NamespacePrefix)
			if err != nil {
				return nil, err
			}
			// Rehydrate live records + tombstones so Get & ExpectedRevision stay exact.
			for _, st := range dynCP.Records {
				if st.Deleted {
					records[st.ID] = Record{ID: st.ID, Revision: st.Revision, Deleted: true}
				}
			}
			snapRecs, err := idx.SnapshotAllRecords()
			if err != nil {
				_ = idx.Close()
				return nil, err
			}
			for _, r := range snapRecs {
				records[r.ID] = r
			}
		}
	}
	if idx == nil {
		routing := savedRouting
		if routing == nil {
			routing, err = NewDynamicRouting(col.Config.Metric, initialCentroids(col.Dimension, col.InitialShards, col.Config.Metric))
			if err != nil {
				return nil, err
			}
		}
		idx, err = NewDynamicShardedIndex(col.Dimension, col.Config, col.SegmentPolicy, col.SplitMerge, routing, m.cache, m.objects, col.NamespacePrefix)
		if err != nil {
			return nil, err
		}
	}

	// 5. Replay WAL suffix entries in LSN order.
	sort.Slice(walEntries, func(a, b int) bool { return walEntries[a].LSN < walEntries[b].LSN })
	if len(walEntries) > 0 {
		batch := make([]Record, 0, len(walEntries))
		for _, we := range walEntries {
			if we.LSN > maxLSN {
				maxLSN = we.LSN
			}
			batch = append(batch, we.Record)
			if prev, ok := records[we.Record.ID]; !ok || we.Record.Revision > prev.Revision {
				records[we.Record.ID] = cloneRecord(we.Record)
			}
			if we.RequestID != "" {
				receipts[we.RequestID] = receipt{
					Digest:    we.Digest,
					Record:    cloneRecord(we.Record),
					CreatedMS: we.CreatedMS,
				}
			}
		}
		if err := idx.Apply(batch); err != nil {
			_ = idx.Close()
			return nil, err
		}
	}

	bytesPerEl := estimateBytesPerRecord(col.Dimension, col.Config.Quantization)
	var liveCount int64
	for _, r := range records {
		if !r.Deleted {
			liveCount++
		}
	}
	return &collectionRuntime{
		meta:       col,
		index:      idx,
		records:    records,
		receipts:   receipts,
		walLSN:     maxLSN,
		liveCount:  liveCount,
		estBytes:   liveCount * bytesPerEl,
		bytesPerEl: bytesPerEl,
	}, nil
}

// Collection deletion is a recoverable saga: Catalog hides the name and records
// this job atomically, then the collection is fenced, objects and KV are removed,
// and finally the Catalog job is acknowledged. No cross-route commit is needed.
func (m *CollectionManager) checkCollectionWritable(ctx context.Context, tx transactionAPI, col Collection) error {
	_, err := tx.Get(ctx, []byte(m.colPrefix(col)+"deleted"))
	if err == nil {
		return ErrFenced
	}
	if tikverr.IsErrNotFound(err) {
		return nil
	}
	return err
}
func (m *CollectionManager) cleanupCollection(ctx context.Context, col Collection) error {
	if m.repo == nil {
		return nil
	}
	tombstone := []byte(m.colPrefix(col) + "deleted")
	tx, err := m.repo.begin()
	if err != nil {
		return err
	}
	if err = tx.Set(tombstone, []byte(col.CollectionID)); err == nil {
		err = tx.Commit(ctx)
	}
	tx.Rollback()
	if err != nil {
		return err
	}
	if m.objects != nil {
		if d, ok := m.objects.Client.(interface {
			DeletePrefix(context.Context, string, string) error
		}); ok {
			if err = d.DeletePrefix(ctx, m.objects.Bucket, col.NamespacePrefix); err != nil {
				return err
			}
		}
	}
	start := []byte(m.colPrefix(col))
	end := append(append([]byte(nil), start[:len(start)-1]...), start[len(start)-1]+1)
	for {
		tx, err = m.repo.begin()
		if err != nil {
			return err
		}
		it, e := tx.Iter(start, end)
		if e != nil {
			tx.Rollback()
			return e
		}
		var keys [][]byte
		for it.Valid() && len(keys) < 256 {
			if string(it.Key()) != string(tombstone) {
				keys = append(keys, append([]byte(nil), it.Key()...))
			}
			if e = it.Next(); e != nil {
				break
			}
		}
		it.Close()
		if e != nil {
			tx.Rollback()
			return e
		}
		if len(keys) == 0 {
			tx.Rollback()
			break
		}
		for _, key := range keys {
			if e = tx.Delete(key); e != nil {
				break
			}
		}
		if e == nil {
			e = tx.Commit(ctx)
		}
		tx.Rollback()
		if e != nil {
			return e
		}
	}
	tx, err = m.repo.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = tx.Delete([]byte(m.repo.Prefix + "catalog/gc/" + col.CollectionID)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (m *CollectionManager) resumeCollectionCleanup(ctx context.Context) error {
	tx, err := m.repo.begin()
	if err != nil {
		return err
	}
	it, err := tx.Iter([]byte(m.repo.Prefix+"catalog/gc/"), []byte(m.repo.Prefix+"catalog/gc0"))
	if err != nil {
		tx.Rollback()
		return err
	}
	var jobs []Collection
	for it.Valid() {
		var col Collection
		if err = json.Unmarshal(it.Value(), &col); err != nil {
			break
		}
		jobs = append(jobs, col)
		if err = it.Next(); err != nil {
			break
		}
	}
	it.Close()
	tx.Rollback()
	if err != nil {
		return err
	}
	for _, col := range jobs {
		if err = m.cleanupCollection(ctx, col); err != nil {
			return err
		}
	}
	return nil
}

// The persisted checkpoint LSN is the durable WAL-GC watermark. Publish the
// checkpoint first, then delete bounded batches; a crash can leave extra WAL,
// never remove records needed for recovery. Load resumes unfinished batches.
func (m *CollectionManager) trimCheckpointWAL(ctx context.Context, col Collection) error {
	for {
		tx, err := m.repo.begin()
		if err != nil {
			return err
		}
		raw, err := tx.Get(ctx, m.colCheckpointKey(col))
		if tikverr.IsErrNotFound(err) {
			tx.Rollback()
			return nil
		}
		if err != nil {
			tx.Rollback()
			return err
		}
		var cp CollectionCheckpointMeta
		if err = json.Unmarshal(raw, &cp); err != nil {
			tx.Rollback()
			return err
		}
		if cp.CheckpointLSN == 0 {
			tx.Rollback()
			return nil
		}
		start := []byte(m.colPrefix(col) + "wal/")
		end := []byte(fmt.Sprintf("%swal/%020d", m.colPrefix(col), cp.CheckpointLSN+1))
		if cp.CheckpointLSN == ^uint64(0) {
			end = []byte(m.colPrefix(col) + "wal0")
		}
		it, err := tx.Iter(start, end)
		if err != nil {
			tx.Rollback()
			return err
		}
		var keys [][]byte
		for it.Valid() && len(keys) < 256 {
			keys = append(keys, append([]byte(nil), it.Key()...))
			if err = it.Next(); err != nil {
				break
			}
		}
		it.Close()
		if err != nil {
			tx.Rollback()
			return err
		}
		if len(keys) == 0 {
			tx.Rollback()
			return nil
		}
		for _, key := range keys {
			if err = tx.Delete(key); err != nil {
				break
			}
		}
		if err == nil {
			err = tx.Commit(ctx)
		}
		tx.Rollback()
		if err != nil {
			return err
		}
	}
}
