package vector

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"sort"
	"strings"
	"time"

	"example.com/vector-storage/internal/blobstate"
)

// PartitionStatus summarizes the live durability and HNSW indexing progress of one partition.
type PartitionStatus struct {
	DataPartition  DataPartitionID  `json:"data_partition"`
	IndexPartition IndexPartitionID `json:"index_partition"`
	WALHead        uint64           `json:"wal_head"`
	WALFloor       uint64           `json:"wal_floor"`
	HNSWCursor     uint64           `json:"hnsw_cursor"`
	WALLag         uint64           `json:"wal_lag"`
	LiveRecords    int              `json:"live_records"`
	GraphNodes     int              `json:"graph_nodes"`
	StaleNodes     int              `json:"stale_nodes"`
	GrowingRecords int              `json:"growing_records"`
	NeedsRebuild   bool             `json:"needs_rebuild"`
	Dimension      int              `json:"dimension"`
}

// MutationGroupStats reports live queue depth and configured batch bounds per partition.
type MutationGroupStats struct {
	Partition  string `json:"partition"`
	QueueDepth int    `json:"queue_depth"`
	QueueBytes int    `json:"queue_bytes"`
	MaxRecords int    `json:"max_records"`
	MaxBytes   int    `json:"max_bytes"`
	Running    bool   `json:"running"`
}

func (b *mutationGroup) setLimits(maxRecords, maxBytes int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if maxRecords > 0 {
		b.maxRecords = maxRecords
	}
	if maxBytes > 0 {
		b.maxBytes = maxBytes
	}
	if b.coalesce != nil {
		b.coalesce.maxRecords = b.limitRecords()
		b.coalesce.maxBytes = b.limitBytes()
	}
	b.signalLocked()
}

func (b *mutationGroup) stats() MutationGroupStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return MutationGroupStats{
		Partition:  b.partition,
		QueueDepth: len(b.queue),
		QueueBytes: b.bytes,
		MaxRecords: b.limitRecords(),
		MaxBytes:   b.limitBytes(),
		Running:    b.running,
	}
}

func (g *localMutationGroups) setLimits(maxRecords, maxBytes int) {
	if g == nil {
		return
	}
	g.mu.Lock()
	if maxRecords > 0 {
		g.maxRecords = maxRecords
	}
	if maxBytes > 0 {
		g.maxBytes = maxBytes
	}
	groups := make([]*mutationGroup, 0, len(g.groups))
	for _, grp := range g.groups {
		groups = append(groups, grp)
	}
	g.mu.Unlock()
	for _, grp := range groups {
		grp.setLimits(maxRecords, maxBytes)
	}
}

func (g *localMutationGroups) stats() []MutationGroupStats {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	groups := make([]*mutationGroup, 0, len(g.groups))
	for _, grp := range g.groups {
		groups = append(groups, grp)
	}
	g.mu.Unlock()
	out := make([]MutationGroupStats, 0, len(groups))
	for _, grp := range groups {
		out = append(out, grp.stats())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Partition < out[j].Partition })
	return out
}

func (r *Repository) SetMutationGroupLimits(maxRecords, maxBytes int) {
	if r != nil && r.localMutations != nil {
		r.localMutations.setLimits(maxRecords, maxBytes)
	}
}

func (r *Repository) BlobStateStats() []blobstate.DomainStats {
	if r == nil || r.blobStats == nil {
		return nil
	}
	return r.blobStats()
}

func (r *Repository) MutationGroupStats() []MutationGroupStats {
	if r == nil || r.localMutations == nil {
		return nil
	}
	return r.localMutations.stats()
}

func (r *Repository) logHeadAndFloor(ctx context.Context) (head uint64, floor uint64, err error) {
	tx, err := r.beginDataRead(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	head, err = r.logHead(ctx, tx)
	if err != nil {
		return 0, 0, err
	}
	floor, err = r.readCounter(ctx, tx, "log-floor")
	return head, floor, err
}

func (p *PartitionedService) SetRuntimeController(ctrl *RuntimeController) {
	p.runtime = ctrl
}

func (p *PartitionedService) RuntimeController() *RuntimeController {
	return p.runtime
}

func (p *PartitionedService) BlobStateStats() []blobstate.DomainStats {
	if p == nil {
		return nil
	}
	for _, repo := range p.data {
		if repo != nil {
			return repo.BlobStateStats()
		}
	}
	return nil
}

func (p *PartitionedService) MutationGroupStats() []MutationGroupStats {
	if p == nil {
		return nil
	}
	for _, repo := range p.data {
		if repo != nil {
			return repo.MutationGroupStats()
		}
	}
	return nil
}

func (p *PartitionedService) PartitionStatuses(ctx context.Context) ([]PartitionStatus, error) {
	out := make([]PartitionStatus, 0, len(p.layout.Bindings))
	for _, b := range p.layout.Bindings {
		repo := p.data[b.Data]
		st := PartitionStatus{
			DataPartition:  b.Data,
			IndexPartition: b.Index,
			Dimension:      p.dimension,
		}
		if repo != nil {
			head, floor, err := repo.logHeadAndFloor(ctx)
			if err != nil {
				return nil, fmt.Errorf("partition %d log status: %w", b.Data, err)
			}
			st.WALHead = head
			st.WALFloor = floor
		}
		if idx, ok := p.indexes[b.Index]; ok {
			if svc, ok := idx.(*Service); ok {
				st.HNSWCursor = svc.Cursor()
				if svc.Index != nil {
					is := svc.Index.Stats()
					st.LiveRecords = is.Live
					st.GraphNodes = is.GraphNodes
					st.StaleNodes = is.StaleNodes
					st.GrowingRecords = is.GrowingRecords
					st.NeedsRebuild = svc.Index.NeedsRebuild()
				}
			}
		}
		if st.WALHead > st.HNSWCursor {
			st.WALLag = st.WALHead - st.HNSWCursor
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DataPartition < out[j].DataPartition })
	return out, nil
}

func (p *PartitionedService) indexForDataPartition(pid DataPartitionID) (PartitionIndex, error) {
	for _, b := range p.layout.Bindings {
		if b.Data == pid {
			idx, ok := p.indexes[b.Index]
			if !ok {
				return nil, ErrPartitionUnavailable
			}
			return idx, nil
		}
	}
	return nil, ErrNotFound
}

func (p *PartitionedService) SyncPartition(ctx context.Context, pid DataPartitionID) error {
	idx, err := p.indexForDataPartition(pid)
	if err != nil {
		return err
	}
	return idx.Sync(ctx)
}

func (p *PartitionedService) CheckpointPartition(ctx context.Context, pid DataPartitionID) (Manifest, error) {
	idx, err := p.indexForDataPartition(pid)
	if err != nil {
		return Manifest{}, err
	}
	return idx.Checkpoint(ctx)
}

func (p *PartitionedService) RebuildPartition(ctx context.Context, pid DataPartitionID) error {
	idx, err := p.indexForDataPartition(pid)
	if err != nil {
		return err
	}
	return idx.Rebuild(ctx)
}

func (p *PartitionedService) maybeLogSlow(kind string, dur time.Duration, detail ...any) {
	if p.runtime == nil {
		return
	}
	var thresh int64
	if kind == "write" {
		thresh = p.runtime.SlowWriteMS()
	} else {
		thresh = p.runtime.SlowQueryMS()
	}
	if thresh > 0 && dur.Milliseconds() >= thresh {
		args := append([]any{"kind", kind, "duration_ms", dur.Milliseconds(), "threshold_ms", thresh}, detail...)
		slog.Warn("slow_operation", args...)
	}
}

func (p *PartitionedService) renderStandaloneMetrics(ctx context.Context, includeStorage bool) (string, error) {
	var b strings.Builder
	if includeStorage {
		parts, err := p.PartitionStatuses(ctx)
		if err != nil {
			return "", err
		}
		b.WriteString("# TYPE vecdb_partition_wal_head gauge\n")
		for _, pt := range parts {
			fmt.Fprintf(&b, "vecdb_partition_wal_head{partition=%q,index=%q} %d\n", fmt.Sprintf("%d", pt.DataPartition), pt.IndexPartition, pt.WALHead)
		}
		b.WriteString("# TYPE vecdb_partition_hnsw_cursor gauge\n")
		for _, pt := range parts {
			fmt.Fprintf(&b, "vecdb_partition_hnsw_cursor{partition=%q,index=%q} %d\n", fmt.Sprintf("%d", pt.DataPartition), pt.IndexPartition, pt.HNSWCursor)
		}
		b.WriteString("# TYPE vecdb_partition_wal_lag gauge\n")
		for _, pt := range parts {
			fmt.Fprintf(&b, "vecdb_partition_wal_lag{partition=%q,index=%q} %d\n", fmt.Sprintf("%d", pt.DataPartition), pt.IndexPartition, pt.WALLag)
		}
		b.WriteString("# TYPE vecdb_partition_live_records gauge\n")
		for _, pt := range parts {
			fmt.Fprintf(&b, "vecdb_partition_live_records{partition=%q,index=%q} %d\n", fmt.Sprintf("%d", pt.DataPartition), pt.IndexPartition, pt.LiveRecords)
		}
		b.WriteString("# TYPE vecdb_partition_stale_nodes gauge\n")
		for _, pt := range parts {
			fmt.Fprintf(&b, "vecdb_partition_stale_nodes{partition=%q,index=%q} %d\n", fmt.Sprintf("%d", pt.DataPartition), pt.IndexPartition, pt.StaleNodes)
		}
		b.WriteString("# TYPE vecdb_partition_growing_records gauge\n")
		for _, pt := range parts {
			fmt.Fprintf(&b, "vecdb_partition_growing_records{partition=%q,index=%q} %d\n", fmt.Sprintf("%d", pt.DataPartition), pt.IndexPartition, pt.GrowingRecords)
		}
	}

	if domains := p.BlobStateStats(); len(domains) > 0 {
		b.WriteString("# TYPE vecdb_blobstate_revision gauge\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_revision{domain=%q} %d\n", d.Domain, d.Revision)
		}
		b.WriteString("# TYPE vecdb_blobstate_keys gauge\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_keys{domain=%q} %d\n", d.Domain, d.Keys)
		}
		b.WriteString("# TYPE vecdb_blobstate_segment_bytes gauge\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_segment_bytes{domain=%q} %d\n", d.Domain, d.SegmentBytes)
		}
		b.WriteString("# TYPE vecdb_blobstate_appends_total counter\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_appends_total{domain=%q} %d\n", d.Domain, d.Appends)
		}
		b.WriteString("# TYPE vecdb_blobstate_append_errors_total counter\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_append_errors_total{domain=%q} %d\n", d.Domain, d.AppendErrors)
		}
		b.WriteString("# TYPE vecdb_blobstate_append_bytes_total counter\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_append_bytes_total{domain=%q} %d\n", d.Domain, d.AppendBytes)
		}
		b.WriteString("# TYPE vecdb_blobstate_append_duration_seconds_total counter\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_append_duration_seconds_total{domain=%q} %.6f\n", d.Domain, float64(d.AppendDurationNS)/1e9)
		}
		b.WriteString("# TYPE vecdb_blobstate_rotations_total counter\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_rotations_total{domain=%q} %d\n", d.Domain, d.Rotations)
		}
		b.WriteString("# TYPE vecdb_blobstate_checkpoints_total counter\n")
		for _, d := range domains {
			fmt.Fprintf(&b, "vecdb_blobstate_checkpoints_total{domain=%q} %d\n", d.Domain, d.Checkpoints)
		}
	}

	if groups := p.MutationGroupStats(); len(groups) > 0 {
		b.WriteString("# TYPE vecdb_mutation_group_queue_depth gauge\n")
		for _, g := range groups {
			fmt.Fprintf(&b, "vecdb_mutation_group_queue_depth{partition=%q} %d\n", g.Partition, g.QueueDepth)
		}
		b.WriteString("# TYPE vecdb_mutation_group_limit_records gauge\n")
		for _, g := range groups {
			fmt.Fprintf(&b, "vecdb_mutation_group_limit_records{partition=%q} %d\n", g.Partition, g.MaxRecords)
		}
	}

	cfg := p.runtime.Snapshot()
	ro := 0
	if cfg.ReadOnly {
		ro = 1
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fmt.Fprintf(&b, "# TYPE vecdb_runtime_read_only gauge\nvecdb_runtime_read_only %d\n", ro)
	fmt.Fprintf(&b, "# TYPE vecdb_runtime_default_ef_search gauge\nvecdb_runtime_default_ef_search %d\n", cfg.DefaultEFSearch)
	fmt.Fprintf(&b, "# TYPE vecdb_runtime_sync_interval_ms gauge\nvecdb_runtime_sync_interval_ms %d\n", cfg.SyncIntervalMS)
	fmt.Fprintf(&b, "# TYPE vecdb_go_goroutines gauge\nvecdb_go_goroutines %d\n", runtime.NumGoroutine())
	fmt.Fprintf(&b, "# TYPE vecdb_go_heap_alloc_bytes gauge\nvecdb_go_heap_alloc_bytes %d\n", ms.HeapAlloc)
	return b.String(), nil
}

// Metrics exposes Prometheus metrics for standalone PartitionedService (including FStore mode).
func (p *PartitionedService) Metrics(ctx context.Context) (string, error) {
	return p.renderStandaloneMetrics(ctx, true)
}

// LocalMetrics exposes lock-light local process metrics without storage round-trips.
func (p *PartitionedService) LocalMetrics() (string, error) {
	return p.renderStandaloneMetrics(context.Background(), false)
}
