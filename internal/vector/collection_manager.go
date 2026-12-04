package vector

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
)

type collectionRuntime struct {
	mu         sync.Mutex
	meta       Collection
	index      *DynamicShardedIndex
	records    map[string]Record
	receipts   map[string]receipt
	estBytes   int64
	liveCount  int64
	bytesPerEl int64
}

func estimateBytesPerRecord(dim int, quant string) int64 {
	// Approximate RAM/mmap footprint per live record (HNSW links + vector + metadata).
	switch quant {
	case QuantSQ8:
		return int64(dim) + 256
	case QuantF32:
		return int64(dim)*4 + 256
	default:
		return int64(dim)*12 + 256
	}
}

// CollectionManager hosts multiple isolated tenants and collections inside a
// single shared server process (sharing TiKV client, S3 Objects, and SegmentCache)
// with per-tenant RBAC, QPS/concurrency limiters, storage quotas, and online Split/Merge.
type CollectionManager struct {
	mu        sync.RWMutex
	closed    bool
	catalog   *Catalog
	limiter   *TenantLimiter
	cache     *SegmentCache
	ownsCache bool
	objects   *Objects
	runtimes  map[string]*collectionRuntime // collectionID -> runtime
}

func NewCollectionManager(repo *Repository, objects *Objects, cache *SegmentCache) (*CollectionManager, error) {
	ownsCache := false
	if cache == nil {
		var err error
		cache, err = NewSegmentCache("")
		if err != nil {
			return nil, err
		}
		ownsCache = true
	}
	return &CollectionManager{
		catalog:   NewCatalog(repo),
		limiter:   NewTenantLimiter(),
		cache:     cache,
		ownsCache: ownsCache,
		objects:   objects,
		runtimes:  map[string]*collectionRuntime{},
	}, nil
}

func (m *CollectionManager) Catalog() *Catalog { return m.catalog }

func (m *CollectionManager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	rts := m.runtimes
	m.runtimes = nil
	m.mu.Unlock()

	for _, rt := range rts {
		_ = rt.index.Close()
	}
	if m.ownsCache && m.cache != nil {
		return m.cache.Close()
	}
	return nil
}

func (m *CollectionManager) CreateTenant(ctx context.Context, t Tenant) (Tenant, error) {
	created, err := m.catalog.CreateTenant(ctx, t)
	if err != nil {
		return Tenant{}, err
	}
	m.limiter.Configure(created.ID, created.Quota)
	return created, nil
}

func (m *CollectionManager) DeleteTenant(ctx context.Context, tenantID string) error {
	if err := m.catalog.DeleteTenant(ctx, tenantID); err != nil {
		return err
	}
	m.limiter.Remove(tenantID)
	return nil
}

func (m *CollectionManager) Authenticate(rawToken string) (string, Role, bool) {
	return m.catalog.Authenticate(rawToken)
}

func initialCentroids(dim, count int, metric string) [][]float64 {
	centroids := make([][]float64, count)
	for i := 0; i < count; i++ {
		c := make([]float64, dim)
		if count == 1 {
			if metric == MetricCosine {
				c[0] = 1
			}
		} else {
			angle := 2 * math.Pi * float64(i) / float64(count)
			c[0] = math.Cos(angle)
			if dim > 1 {
				c[1] = math.Sin(angle)
			}
		}
		centroids[i] = normalizeCentroid(metric, c)
	}
	return centroids
}

func (m *CollectionManager) CreateCollection(ctx context.Context, tenantID string, req CreateCollectionRequest) (Collection, error) {
	col, err := m.catalog.CreateCollection(ctx, tenantID, req)
	if err != nil {
		return Collection{}, err
	}
	routing, err := NewDynamicRouting(col.Config.Metric, initialCentroids(col.Dimension, col.InitialShards, col.Config.Metric))
	if err != nil {
		_, _ = m.catalog.DropCollection(ctx, tenantID, col.Name)
		return Collection{}, err
	}
	idx, err := NewDynamicShardedIndex(col.Dimension, col.Config, col.SegmentPolicy, col.SplitMerge, routing, m.cache, m.objects, col.NamespacePrefix)
	if err != nil {
		_, _ = m.catalog.DropCollection(ctx, tenantID, col.Name)
		return Collection{}, err
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = idx.Close()
		return Collection{}, errors.New("collection manager closed")
	}
	m.runtimes[col.CollectionID] = &collectionRuntime{
		meta:       col,
		index:      idx,
		records:    map[string]Record{},
		receipts:   map[string]receipt{},
		bytesPerEl: estimateBytesPerRecord(col.Dimension, col.Config.Quantization),
	}
	m.mu.Unlock()
	return col, nil
}

func (m *CollectionManager) DropCollection(ctx context.Context, tenantID, name string) (Collection, error) {
	col, err := m.catalog.DropCollection(ctx, tenantID, name)
	if err != nil {
		return Collection{}, err
	}
	m.mu.Lock()
	rt := m.runtimes[col.CollectionID]
	delete(m.runtimes, col.CollectionID)
	m.mu.Unlock()
	if rt != nil {
		_ = rt.index.Close()
	}
	return col, nil
}

func (m *CollectionManager) runtimeFor(tenantID, name string) (*collectionRuntime, error) {
	col, ok := m.catalog.GetCollection(tenantID, name)
	if !ok {
		return nil, ErrNotFound
	}
	m.mu.RLock()
	rt := m.runtimes[col.CollectionID]
	m.mu.RUnlock()
	if rt == nil {
		return nil, ErrNotFound
	}
	return rt, nil
}

func (m *CollectionManager) tenantUsage(tenantID string) (int64, int64) {
	cols := m.catalog.ListCollections(tenantID)
	var vectors, memBytes int64
	m.mu.RLock()
	for _, col := range cols {
		if rt := m.runtimes[col.CollectionID]; rt != nil {
			rt.mu.Lock()
			vectors += rt.liveCount
			memBytes += rt.estBytes
			rt.mu.Unlock()
		}
	}
	m.mu.RUnlock()
	return vectors, memBytes
}

func (m *CollectionManager) Mutate(ctx context.Context, tenantID, collectionName, id string, mut Mutation, del bool) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return Record{}, err
	}
	if err := m.limiter.AllowWrite(tenantID); err != nil {
		return Record{}, err
	}
	if id == "" || mut.RequestID == "" {
		return Record{}, errors.New("id and request_id are required")
	}
	if !del {
		if err := ValidateVector(mut.Vector, rt.meta.Dimension); err != nil {
			return Record{}, err
		}
	}

	// Storage quota check (deletes always allowed so tenant can free quota).
	if !del {
		rt.mu.Lock()
		existing, exists := rt.records[id]
		alreadyLive := exists && !existing.Deleted
		rt.mu.Unlock()
		if !alreadyLive {
			curVecs, curBytes := m.tenantUsage(tenantID)
			if err := m.limiter.CheckStorageQuota(tenantID, curVecs, curBytes, 1, rt.bytesPerEl, false); err != nil {
				return Record{}, err
			}
		}
	}

	rt.mu.Lock()
	digest := fmt.Sprintf("%s:%t:%v:%v", id, del, mut.Vector, mut.Payload)
	if prev, ok := rt.receipts[mut.RequestID]; ok {
		rt.mu.Unlock()
		if prev.Digest != digest {
			return Record{}, ErrConflict
		}
		return cloneRecord(prev.Record), nil
	}
	old := rt.records[id]
	if mut.ExpectedRevision != nil && *mut.ExpectedRevision != old.Revision {
		rt.mu.Unlock()
		return Record{}, ErrConflict
	}
	rec := Record{
		ID:       id,
		Revision: old.Revision + 1,
		Deleted:  del,
		Payload:  clonePayload(mut.Payload),
	}
	if !del {
		rec.Vector = append([]float64(nil), mut.Vector...)
	}
	if err := rt.index.Apply([]Record{rec}); err != nil {
		rt.mu.Unlock()
		return Record{}, err
	}
	wasLive := old.Revision > 0 && !old.Deleted
	if wasLive && del {
		rt.liveCount--
		rt.estBytes -= rt.bytesPerEl
	} else if !wasLive && !del {
		rt.liveCount++
		rt.estBytes += rt.bytesPerEl
	}
	rt.records[id] = cloneRecord(rec)
	rt.receipts[mut.RequestID] = receipt{Digest: digest, Record: cloneRecord(rec)}
	rt.mu.Unlock()
	return rec, nil
}

func (m *CollectionManager) Get(tenantID, collectionName, id string) (Record, error) {
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return Record{}, err
	}
	release, err := m.limiter.AcquireRead(tenantID)
	if err != nil {
		return Record{}, err
	}
	defer release()

	rt.mu.Lock()
	rec, ok := rt.records[id]
	rt.mu.Unlock()
	if !ok || rec.Deleted {
		return Record{}, ErrNotFound
	}
	return cloneRecord(rec), nil
}

func (m *CollectionManager) Search(ctx context.Context, tenantID, collectionName string, q Search) ([]Hit, QueryStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, QueryStats{}, err
	}
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return nil, QueryStats{}, err
	}
	release, err := m.limiter.AcquireRead(tenantID)
	if err != nil {
		return nil, QueryStats{}, err
	}
	defer release()
	return rt.index.Search(q)
}

func (m *CollectionManager) SplitShard(ctx context.Context, tenantID, collectionName string, shardID IndexPartitionID) (TopologyTask, error) {
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return TopologyTask{}, err
	}
	return rt.index.SplitShard(ctx, shardID)
}

func (m *CollectionManager) MergeShards(ctx context.Context, tenantID, collectionName string, shardA, shardB IndexPartitionID) (TopologyTask, error) {
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return TopologyTask{}, err
	}
	routing := rt.index.Routing()
	sA, okA := routing.ShardByID(shardA)
	sB, okB := routing.ShardByID(shardB)
	if !okA || !okB {
		return TopologyTask{}, ErrNotFound
	}
	counts := rt.index.LiveCounts()
	wA := float64(counts[shardA])
	wB := float64(counts[shardB])
	if wA+wB == 0 {
		wA, wB = 1, 1
	}
	merged := make([]float64, len(sA.Centroid))
	inv := 1.0 / (wA + wB)
	for i := range merged {
		merged[i] = (wA*sA.Centroid[i] + wB*sB.Centroid[i]) * inv
	}
	merged = normalizeCentroid(routing.Metric, merged)
	return rt.index.MergeShards(ctx, shardA, shardB, merged)
}

func (m *CollectionManager) AutoRebalance(ctx context.Context, tenantID, collectionName string) (*TopologyTask, error) {
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return nil, err
	}
	return rt.index.AutoRebalanceTopology(ctx)
}

type CollectionStats struct {
	Collection Collection               `json:"collection"`
	Routing    *ClusterRouting          `json:"routing"`
	Live       int                      `json:"live"`
	ShardLive  map[IndexPartitionID]int `json:"shard_live"`
	Tasks      []TopologyTask           `json:"tasks"`
}

func (m *CollectionManager) Stats(tenantID, collectionName string) (CollectionStats, error) {
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return CollectionStats{}, err
	}
	return CollectionStats{
		Collection: rt.meta,
		Routing:    rt.index.Routing(),
		Live:       rt.index.TotalLive(),
		ShardLive:  rt.index.LiveCounts(),
		Tasks:      rt.index.Tasks(),
	}, nil
}
