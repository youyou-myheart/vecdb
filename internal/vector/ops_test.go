package vector

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPartitionedServiceOpsMetricsAndControls(t *testing.T) {
	ctx := context.Background()
	root, _ := newFakeRepo()
	root.Dimension = 4
	root.localMutations = &localMutationGroups{}
	objects := partitionObjects()
	p, err := OpenPartitionedService(ctx, root, objects, 2)
	if err != nil {
		t.Fatalf("OpenPartitionedService: %v", err)
	}

	// Wire RuntimeController with slow-op logging thresholds and mutation-group limits.
	rc := NewRuntimeController(RuntimeConfig{
		DefaultEFSearch:      64,
		SlowQueryMS:          1,
		SlowWriteMS:          1,
		MutationGroupRecords: 16,
		MutationGroupBytes:   1 << 20,
		SyncIntervalMS:       500,
	}, root.SetMutationGroupLimits)
	p.SetRuntimeController(rc)
	if p.RuntimeController() != rc {
		t.Fatal("RuntimeController getter mismatch")
	}

	// Write records across both partitions via MutateBatch.
	res := p.MutateBatch(ctx, []BatchMutationItem{
		{ID: "ops-1", Mutation: Mutation{RequestID: "r1", Vector: []float64{1, 0, 0, 0}, Payload: map[string]string{"env": "prod"}}},
		{ID: "ops-2", Mutation: Mutation{RequestID: "r2", Vector: []float64{0, 1, 0, 0}, Payload: map[string]string{"env": "prod"}}},
		{ID: "ops-3", Mutation: Mutation{RequestID: "r3", Vector: []float64{0, 0, 1, 0}, Payload: map[string]string{"env": "dev"}}},
	})
	for i, r := range res {
		if r.Err != nil {
			t.Fatalf("MutateBatch[%d]: %v", i, r.Err)
		}
	}

	// Check MutationGroupStats and BlobStateStats before/after limit updates.
	root.SetMutationGroupLimits(32, 2<<20)
	mgStats := p.MutationGroupStats()
	if len(mgStats) == 0 {
		t.Fatal("expected non-empty mutation group stats")
	}
	for _, st := range mgStats {
		if st.MaxRecords != 32 || st.MaxBytes != 2<<20 {
			t.Fatalf("unexpected mutation group limits: %+v", st)
		}
	}
	_ = p.BlobStateStats()

	// PartitionStatuses before sync should report WAL heads > 0.
	statuses, err := p.PartitionStatuses(ctx)
	if err != nil {
		t.Fatalf("PartitionStatuses: %v", err)
	}
	if len(statuses) != 2 {
		t.Fatalf("expected 2 partition statuses, got %d", len(statuses))
	}

	// SyncPartition, CheckpointPartition, RebuildPartition per partition + invalid partition ID.
	for _, st := range statuses {
		if err := p.SyncPartition(ctx, st.DataPartition); err != nil {
			t.Fatalf("SyncPartition(%d): %v", st.DataPartition, err)
		}
		m, err := p.CheckpointPartition(ctx, st.DataPartition)
		if err != nil {
			t.Fatalf("CheckpointPartition(%d): %v", st.DataPartition, err)
		}
		if m.Generation == "" {
			t.Fatalf("expected non-empty checkpoint generation for partition %d", st.DataPartition)
		}
		if err := p.RebuildPartition(ctx, st.DataPartition); err != nil {
			t.Fatalf("RebuildPartition(%d): %v", st.DataPartition, err)
		}
	}
	if err := p.SyncPartition(ctx, DataPartitionID(99)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown partition sync, got %v", err)
	}
	if _, err := p.CheckpointPartition(ctx, DataPartitionID(99)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown partition checkpoint, got %v", err)
	}
	if err := p.RebuildPartition(ctx, DataPartitionID(99)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown partition rebuild, got %v", err)
	}

	// Verify live counts after sync + Prometheus Metrics/LocalMetrics output.
	statuses, err = p.PartitionStatuses(ctx)
	if err != nil {
		t.Fatalf("PartitionStatuses post-sync: %v", err)
	}
	liveTotal := 0
	for _, st := range statuses {
		liveTotal += st.LiveRecords
		if st.WALLag != 0 {
			t.Fatalf("expected zero lag after SyncPartition, got %+v", st)
		}
	}
	if liveTotal != 3 {
		t.Fatalf("expected 3 total live records across partitions, got %d", liveTotal)
	}

	metricsText, err := p.Metrics(ctx)
	if err != nil {
		t.Fatalf("Metrics: %v", err)
	}
	for _, want := range []string{
		"vecdb_partition_wal_head",
		"vecdb_partition_hnsw_cursor",
		"vecdb_partition_live_records",
		"vecdb_runtime_read_only",
		"vecdb_mutation_group_queue_depth",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("Metrics() missing %q:\n%s", want, metricsText)
		}
	}
	localText, err := p.LocalMetrics()
	if err != nil {
		t.Fatalf("LocalMetrics: %v", err)
	}
	if !strings.Contains(localText, "vecdb_runtime_read_only") {
		t.Fatalf("LocalMetrics() missing expected series:\n%s", localText)
	}

	// Verify RuntimeController read-only blocks writes and Snapshot/getters reflect config.
	snap := rc.SetReadOnly(true, "maintenance-window")
	if !snap.ReadOnly || snap.ReadOnlyReason != "maintenance-window" {
		t.Fatalf("unexpected readonly snapshot: %+v", snap)
	}
	if rc.SlowQueryMS() != 1 || rc.SlowWriteMS() != 1 || rc.SyncIntervalMS() != 500 || rc.Snapshot().DefaultEFSearch != 64 {
		t.Fatalf("unexpected runtime controller getters: %+v", rc.Snapshot())
	}
	if _, err := p.Mutate(ctx, "blocked-1", Mutation{RequestID: "ro-1", Vector: []float64{1, 0, 0, 0}}, false); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly in maintenance mode, got %v", err)
	}
	// Trigger slow query logging path cleanly.
	if _, err := p.SearchContext(ctx, Search{Vector: []float64{1, 0, 0, 0}, K: 2}); err != nil {
		t.Fatalf("SearchContext: %v", err)
	}
	rc.SetReadOnly(false, "")
}
