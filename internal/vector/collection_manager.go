package vector

import (
	"context"
	"errors"
	"math"
	"sort"
	"sync"
)

type collectionRuntime struct {
	mu         sync.Mutex
	meta       Collection
	index      *DynamicShardedIndex
	records    map[string]Record
	receipts   map[string]receipt
	walLSN     uint64
	estBytes   int64
	liveCount  int64
	bytesPerEl int64
	writeGroup *collectionWriteGroup
}

func estimateBytesPerRecord(dim int, quant string) int64 {
	// Approximate RAM/mmap footprint per live record (HNSW links + vector + metadata).
	switch quant {
	case QuantBQ:
		return int64(QuantBQBytesPerVector(dim)) + 256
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
	repo      *Repository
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
		repo:      repo,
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
		if rt.writeGroup != nil {
			rt.writeGroup.close()
		}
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

func (m *CollectionManager) RotateAPIKey(ctx context.Context, tenantID, oldKeyID string, role Role) (RotateAPIKeyResult, error) {
	return m.catalog.RotateAPIKey(ctx, tenantID, oldKeyID, role)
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
	if err := m.persistRouting(ctx, col, routing); err != nil {
		_ = idx.Close()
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
		if rt.writeGroup != nil {
			rt.writeGroup.close()
		}
		_ = rt.index.Close()
	}
	return col, m.cleanupCollection(ctx, col)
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

func (m *CollectionManager) ensureWriteGroup(rt *collectionRuntime) *collectionWriteGroup {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.writeGroup == nil {
		rt.writeGroup = newCollectionWriteGroup(m, rt)
	}
	return rt.writeGroup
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

	digest, _, err := fastMutationDigest(id, mut, del)
	if err != nil {
		return Record{}, err
	}
	req := &collectionMutReq{
		ctx:      ctx,
		id:       id,
		mut:      mut,
		deleted:  del,
		digest:   digest,
		resultCh: make(chan mutationResult, 1),
	}
	wg := m.ensureWriteGroup(rt)
	wg.submit(ctx, []*collectionMutReq{req})
	select {
	case res := <-req.resultCh:
		return res.record, res.err
	case <-ctx.Done():
		return Record{}, ctx.Err()
	}
}

// MutateBatch executes a batch of mutations for a single tenant collection through
// the collection's GroupCommit write group in a single durable WAL transaction.
func (m *CollectionManager) MutateBatch(ctx context.Context, tenantID, collectionName string, items []BatchMutationItem) []BatchMutationResult {
	out := make([]BatchMutationResult, len(items))
	if len(items) == 0 {
		return out
	}
	if err := ctx.Err(); err != nil {
		for i := range out {
			out[i].Err = err
		}
		return out
	}
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		for i := range out {
			out[i].Err = err
		}
		return out
	}
	if err := m.limiter.AllowWrite(tenantID); err != nil {
		for i := range out {
			out[i].Err = err
		}
		return out
	}
	curVecs, curBytes := m.tenantUsage(tenantID)
	type pendingItem struct {
		idx int
		req *collectionMutReq
	}
	pending := make([]pendingItem, 0, len(items))
	var newCount int64
	for i, it := range items {
		if it.ID == "" || it.Mutation.RequestID == "" {
			out[i].Err = errors.New("id and request_id are required")
			continue
		}
		if !it.Deleted {
			if err := ValidateVector(it.Mutation.Vector, rt.meta.Dimension); err != nil {
				out[i].Err = err
				continue
			}
			newCount++
			if err := m.limiter.CheckStorageQuota(tenantID, curVecs, curBytes, newCount, newCount*rt.bytesPerEl, false); err != nil {
				out[i].Err = err
				newCount--
				continue
			}
		}
		digest, _, err := fastMutationDigest(it.ID, it.Mutation, it.Deleted)
		if err != nil {
			out[i].Err = err
			continue
		}
		pending = append(pending, pendingItem{
			idx: i,
			req: &collectionMutReq{
				ctx:      ctx,
				id:       it.ID,
				mut:      it.Mutation,
				deleted:  it.Deleted,
				digest:   digest,
				resultCh: make(chan mutationResult, 1),
			},
		})
	}
	if len(pending) == 0 {
		return out
	}
	reqs := make([]*collectionMutReq, len(pending))
	for i, p := range pending {
		reqs[i] = p.req
	}
	wg := m.ensureWriteGroup(rt)
	wg.submit(ctx, reqs)
	for _, p := range pending {
		select {
		case res := <-p.req.resultCh:
			out[p.idx] = BatchMutationResult{Record: res.record, Err: res.err}
		case <-ctx.Done():
			out[p.idx].Err = ctx.Err()
		}
	}
	return out
}

func (m *CollectionManager) Dimension(tenantID, collectionName string) (int, error) {
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return 0, err
	}
	return rt.meta.Dimension, nil
}

func (m *CollectionManager) List(tenantID, collectionName string, opts ListOptions) (RecordPage, error) {
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return RecordPage{}, err
	}
	release, err := m.limiter.AcquireRead(tenantID)
	if err != nil {
		return RecordPage{}, err
	}
	defer release()

	limit := opts.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		return RecordPage{}, ErrInvalidList
	}
	rt.mu.Lock()
	ids := make([]string, 0, len(rt.records))
	for id, r := range rt.records {
		if !opts.IncludeDeleted && r.Deleted {
			continue
		}
		if opts.Cursor != "" && id <= opts.Cursor {
			continue
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	page := RecordPage{}
	more := len(ids) > limit
	if more {
		ids = ids[:limit]
	}
	page.Records = make([]Record, 0, len(ids))
	for _, id := range ids {
		page.Records = append(page.Records, cloneRecord(rt.records[id]))
	}
	if more && len(ids) > 0 {
		page.NextCursor = ids[len(ids)-1]
	}
	rt.mu.Unlock()
	return page, nil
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
	task, err := rt.index.SplitShard(ctx, shardID)
	if err != nil {
		return TopologyTask{}, err
	}
	_ = m.persistRouting(ctx, rt.meta, rt.index.Routing())
	return task, nil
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
	task, err := rt.index.MergeShards(ctx, shardA, shardB, merged)
	if err != nil {
		return TopologyTask{}, err
	}
	_ = m.persistRouting(ctx, rt.meta, rt.index.Routing())
	return task, nil
}

func (m *CollectionManager) AutoRebalance(ctx context.Context, tenantID, collectionName string) (*TopologyTask, error) {
	rt, err := m.runtimeFor(tenantID, collectionName)
	if err != nil {
		return nil, err
	}
	task, err := rt.index.AutoRebalanceTopology(ctx)
	if err != nil {
		return nil, err
	}
	if task != nil {
		_ = m.persistRouting(ctx, rt.meta, rt.index.Routing())
	}
	return task, nil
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
