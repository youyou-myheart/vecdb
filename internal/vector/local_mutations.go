package vector

import (
	"context"
	"sync"
)

// Owned by one storage client and shared by its Repository views. Each logical
// WAL has one drainer: copies of the same view cannot race its next LSN. This is
// local aggregation, not distributed ownership; the journal owner, version/fence checks and
// durable request receipts still arbitrate other processes and background writers.
type localMutationGroups struct {
	mu      sync.Mutex
	closed  bool
	groups  map[string]*mutationGroup
	metrics pipelineMetrics
	// Only explicit pre-proposal size rejection may split internal aggregation.
	// Transport failures and an individual user's transaction are never split.
	splitRejected func(error) bool
	maxRecords    int
	maxBytes      int
}

func (g *localMutationGroups) group(r *Repository) (*mutationGroup, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil, context.Canceled
	}
	if group := g.groups[r.Prefix]; group != nil {
		return group, nil
	}
	if g.groups == nil {
		g.groups = make(map[string]*mutationGroup)
	}
	group := newMutationGroup(context.Background(), r, &g.metrics, r.Prefix)
	group.splitRejected = g.splitRejected
	if g.maxRecords > 0 {
		group.maxRecords = g.maxRecords
	}
	if g.maxBytes > 0 {
		group.maxBytes = g.maxBytes
	}
	group.coalesce = &localCoalescer{maxRecords: group.limitRecords(), maxBytes: group.limitBytes()}
	g.groups[r.Prefix] = group
	return group, nil
}

// Called by the root's once-only backend Close before closing the SDK. Stop
// admission first, then finish every accepted batch without canceling another
// caller's durable commit. Existing per-batch deadlines bound I/O waits.
func (g *localMutationGroups) close() {
	g.mu.Lock()
	g.closed = true
	groups := g.groups
	g.groups = nil
	g.mu.Unlock()
	for _, group := range groups {
		group.close()
	}
}
