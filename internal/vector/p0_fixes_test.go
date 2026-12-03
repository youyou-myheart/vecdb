package vector

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"
)

// fakeGraphRaw wraps fakeRawData to satisfy graphRawClient for unit tests.
type fakeGraphRaw struct {
	*fakeRawData
}

func (f fakeGraphRaw) last(ctx context.Context, start, end []byte) ([]byte, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var keys []string
	for k := range f.data {
		if k >= string(start) && k < string(end) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil, nil, nil
	}
	sort.Strings(keys)
	k := keys[len(keys)-1]
	return []byte(k), bytes.Clone(f.data[k]), nil
}

// P0-2 (Graph): RawKV graph append must be fenced server-side once closeRawRun
// writes the RawKV fence marker, without opening a transactional snapshot.
func TestP0RawGraphAppendFencedAfterCloseRun(t *testing.T) {
	f, _, _ := routedFixture(t)
	enableReferences(f)
	raw := fakeGraphRaw{newFakeRawData()}
	f.c.rawGraph = raw
	f.c.leaseReads = true

	g := f.services[0].graphReplica
	g.writer = testIndexWriterWithReplicaLease(g)
	p, err := f.c.Plan(f.ctx, g.journal.id)
	if err != nil {
		t.Fatal(err)
	}
	if err = g.refreshLease(f.ctx, p); err != nil {
		t.Fatal(err)
	}
	_, token, err := g.writer.snapshot()
	if err != nil && !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	// Claim the initial raw run via syncLeased.
	if err = f.services[0].Sync(f.ctx); err != nil {
		t.Fatal(err)
	}
	head, token, err := g.writer.snapshot()
	if err != nil || head.RawActive == nil {
		t.Fatalf("expected active raw run, head=%+v err=%v", head, err)
	}
	run := *head.RawActive

	// Simulate a successor closing the raw run (e.g., due to clock skew while
	// this publisher's local monotonic lease is still live).
	if err = g.journal.closeRawRun(f.ctx, token); err != nil {
		t.Fatal(err)
	}

	// proposeRawSlot must reject with ErrFenced using only RawKV (no TxnKV).
	origBegin := f.r.beginTxn
	f.r.beginTxn = func() (transactionAPI, error) {
		return nil, errors.New("proposeRawSlot must not open a TxnKV transaction")
	}
	defer func() { f.r.beginTxn = origBegin }()

	err = g.journal.proposeRawSlot(f.ctx, g.writer, token, run, head.Committed.Sequence+1, []byte("orphaned"))
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced after closeRawRun, got %v", err)
	}
}

// P0-3: Fast-path appendDelta must not retry WriteConflict with a newer StartTS,
// and commitWithAuthority must reject transactions whose StartTS >= commitExpiry.
func TestP0FastAppendDoesNotRetryWriteConflictAndChecksExpiry(t *testing.T) {
	f, _, o := routedFixture(t)
	enableReferences(f)
	f.c.leaseReads = true
	g := f.services[0].graphReplica
	g.writer = testIndexWriterWithReplicaLease(g)
	p, err := f.c.Plan(f.ctx, g.journal.id)
	if err != nil {
		t.Fatal(err)
	}
	if err = g.refreshLease(f.ctx, p); err != nil {
		t.Fatal(err)
	}
	if err = f.services[0].Sync(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.write(t, "k1", false)
	q := deliveryFor(t, f, o, 0)
	if err = g.enqueue(f.ctx, q); err != nil {
		t.Fatal(err)
	}

	// Inject WriteConflict and count commit attempts; fastAppend must stop after 1.
	attempts := 0
	origBegin := f.r.beginTxn
	f.r.beginTxn = func() (transactionAPI, error) {
		attempts++
		return origBegin()
	}
	f.db.commitErr = indexWriteConflict()
	err = f.services[0].Sync(f.ctx)
	f.db.commitErr = nil
	f.r.beginTxn = origBegin
	if err == nil {
		t.Fatal("expected WriteConflict to fail fastAppend")
	}
	if attempts != 1 {
		t.Fatalf("fastAppend retried WriteConflict (%d attempts), risking tombstone bypass", attempts)
	}

	// Now advance PD time past lease expiry while local monotonic lease is still live.
	if err = f.services[0].Sync(f.ctx); err != nil {
		t.Fatal(err)
	}
	h, token, err := g.writer.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	expiry, err := g.writer.commitExpiry(token)
	if err != nil {
		t.Fatal(err)
	}
	f.db.nowMillis = expiry // PD clock >= commitExpiry
	_, err = g.journal.commitWithAuthority(f.ctx, h, h.Committed.DataOffset+1, "delta", Manifest{}, nil, nil, []byte("x"), token, g.writer)
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced when txnMillis >= commitExpiry, got %v", err)
	}
}

// P0-4: Plain TxnKV appendLease must verify writeGuardKey before writing and
// must never overwrite a successor's guard or WAL entries on retry.
func TestP0AppendLeaseCannotOverwriteSupersededGuard(t *testing.T) {
	ctx := context.Background()
	repo, db := newFakeRepo()
	db.nowMillis = 1000
	guardKey := repo.Prefix + "cluster/write-epochs/data-0000"
	db.data[guardKey] = []byte("2") // Successor epoch 2 already took ownership.

	stale := &appendLease{
		owner: Ownership{Partition: sourceID(0), Epoch: 1, Session: "old"},
		guard: []byte(guardKey),
		token: []byte("1"),
	}
	confirmAppendGrant(t, stale, 1, db.nowMillis+60000, time.Minute)

	req := preparedRequest(t, repo, "a", Mutation{RequestID: "req-1", Vector: []float64{1, 2}}, false)
	_, err := repo.appendGroup(ctx, []*mutationRequest{req}, stale)
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced when guard belongs to epoch 2, got %v", err)
	}
	if got := string(db.data[guardKey]); got != "2" {
		t.Fatalf("stale writer overwrote successor guard key to %q", got)
	}
	if _, exists := db.data[string(repo.logKey(1))]; exists {
		t.Fatal("stale writer committed log entry despite superseded guard")
	}
}

// P0-6: CleanupRegistry deletes expired session-scoped replica owners, orphaned
// assignments, and expired nodes while preserving monotonic non-replica leases,
// and readSearchRoutes / nodesIn survive large numbers of expired keys.
func TestP0CleanupRegistryAndExpiredRouteScan(t *testing.T) {
	ctx := context.Background()
	repo, db := newFakeRepo()
	db.nowMillis = 100_000
	c := &Coordinator{root: repo, ttl: 5_000}
	layout, err := newLayout(1)
	if err != nil {
		t.Fatal(err)
	}
	leader := Ownership{Partition: masterLeaseID, Node: "m1", Session: "ms1", URL: "http://127.0.0.1:1", Epoch: 1, Expires: db.nowMillis + 5000, Ready: true}
	db.data[string(c.nodeKey(leader.Node))] = mustJSON(t, ClusterNode{ID: leader.Node, Session: leader.Session, URL: leader.URL, Roles: []string{RoleMaster}, Expires: db.nowMillis + 5000})
	db.data[string(c.ownerKey(masterLeaseID))] = mustJSON(t, leader)
	db.data[string(c.fenceKey(masterLeaseID))] = mustJSON(t, leader)
	db.data[string(c.ownerKey(sourceID(0)))] = mustJSON(t, Ownership{Partition: sourceID(0), Node: "w1", Session: "s1", URL: "http://127.0.0.1:2", Epoch: 9, Expires: 1})

	liveNode := ClusterNode{ID: "w-live", Session: "s-live", URL: "http://127.0.0.1:3", Roles: []string{RoleWorker}, Expires: db.nowMillis + 5000}
	db.data[string(c.nodeKey(liveNode.ID))] = mustJSON(t, liveNode)
	liveReplica := replicaID("index-0000", liveNode)
	db.data[string(c.ownerKey(liveReplica))] = mustJSON(t, Ownership{Partition: liveReplica, Node: liveNode.ID, Session: liveNode.Session, URL: liveNode.URL, Epoch: 1, Expires: db.nowMillis + 5000, Ready: true})
	plan := ReplicaPlan{Desired: []Assignment{{Partition: liveReplica, Node: liveNode.ID, Session: liveNode.Session, URL: liveNode.URL}}, Serving: []Assignment{{Partition: liveReplica, Node: liveNode.ID, Session: liveNode.Session, URL: liveNode.URL}}, Publisher: liveReplica}
	db.data[string(c.planKey("index-0000"))] = mustJSON(t, plan)

	// Seed 1,100 expired nodes and 4,200 expired session-scoped replica owners.
	for i := 0; i < 1100; i++ {
		n := ClusterNode{ID: fmt.Sprintf("old-node-%04d", i), Session: "dead", URL: "http://127.0.0.1:9", Roles: []string{RoleWorker}, Expires: 1}
		db.data[string(c.nodeKey(n.ID))] = mustJSON(t, n)
	}
	for i := 0; i < 4200; i++ {
		part := IndexPartitionID(fmt.Sprintf("index-0000~dead-%04d", i))
		db.data[string(c.ownerKey(part))] = mustJSON(t, Ownership{Partition: part, Node: "old", Session: "dead", URL: "http://127.0.0.1:9", Epoch: 1, Expires: 1})
		if i < 10 {
			db.data[string(c.assignmentKey(part))] = mustJSON(t, Assignment{Partition: part, Node: "old", Session: "dead", URL: "http://127.0.0.1:9"})
		}
	}

	// Even before GC runs, nodesIn and readSearchRoutes must succeed.
	nodes, err := c.Nodes(ctx)
	if err != nil || len(nodes) != 2 {
		t.Fatalf("nodesIn failed with expired records: nodes=%v err=%v", nodes, err)
	}
	cs := &ClusterService{
		root:               repo,
		coordinator:        c,
		replicas:           2,
		PartitionedService: &PartitionedService{layout: layout, data: map[DataPartitionID]*Repository{0: repo}},
	}
	routes, err := cs.readSearchRoutes(ctx)
	if err != nil || len(routes.ReplicaOwners["index-0000"].Owners) != 1 {
		t.Fatalf("readSearchRoutes failed with >4096 expired owners: err=%v owners=%+v", err, routes.ReplicaOwners)
	}

	// CleanupRegistry must delete expired session-scoped keys and nodes while
	// keeping _master, data-0000, live replica, and live node intact.
	deleted, err := c.CleanupRegistry(ctx, leader, layout, 64)
	if err != nil || deleted != 64 {
		t.Fatalf("expected 64 bounded deletions, got deleted=%d err=%v", deleted, err)
	}
	if _, ok := db.data[string(c.ownerKey(masterLeaseID))]; !ok {
		t.Fatal("_master owner key was deleted")
	}
	if _, ok := db.data[string(c.ownerKey(sourceID(0)))]; !ok {
		t.Fatal("monotonic data-0000 owner key was deleted")
	}
	if _, ok := db.data[string(c.ownerKey(liveReplica))]; !ok {
		t.Fatal("live replica owner key was deleted")
	}
	if _, ok := db.data[string(c.nodeKey(liveNode.ID))]; !ok {
		t.Fatal("live node key was deleted")
	}
}

// P0-7: saveCheckpoint must reject manifests whose Offset does not match pos.DataOffset.
func TestP0SaveCheckpointRejectsOffsetMismatch(t *testing.T) {
	f := newGraphFixture(t)
	g := f.services[0].graphReplica
	err := g.journal.saveCheckpoint(f.ctx, g.repo, GraphPosition{Sequence: 1, DataOffset: 10, Hash: "h"}, Manifest{Offset: 15}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "checkpoint offset mismatch") {
		t.Fatalf("expected checkpoint offset mismatch, got %v", err)
	}
}

// P0-9: validateGraphBytes must reject capacity == 0 snapshots (preventing realloc(ptr,0) UB).
func TestP0ValidateGraphBytesRejectsZeroCapacity(t *testing.T) {
	idx := mustGraph(t, 2)
	snap, err := idx.ExportState()
	if err != nil {
		t.Fatal(err)
	}
	// Overwrite max_elements_ (offset 8..16) to 0 on an empty graph snapshot.
	binary.LittleEndian.PutUint64(snap.Graph[8:16], 0)
	if _, err := RestoreHNSW(snap); err == nil {
		t.Fatal("RestoreHNSW accepted capacity == 0 snapshot")
	}
}

// P0-10: Poisoned index refuses ExportState/Rebuild and self-heals on replaceGraphLocked.
func TestP0PoisonedIndexBlocksExportAndHealsOnReplace(t *testing.T) {
	idx := mustGraph(t, 2)
	d, err := idx.GenerateDelta([]Record{{ID: "a", Revision: 1, Vector: []float64{1, 2}}})
	if err != nil {
		t.Fatal(err)
	}
	d.Native = d.Native[:len(d.Native)-1]
	if err = idx.ApplyDelta(d, false); err == nil {
		t.Fatal("expected corrupted delta to fail and poison index")
	}
	if _, err = idx.ExportState(); !errors.Is(err, ErrGraphCorrupt) {
		t.Fatalf("ExportState allowed poisoned graph: %v", err)
	}
	if err = idx.Rebuild(context.Background()); !errors.Is(err, ErrGraphCorrupt) {
		t.Fatalf("Rebuild allowed poisoned graph: %v", err)
	}

	// Self-heal by replacing with a clean graph (same path used by restoreCheckpoint/reset).
	fresh := mustGraph(t, 2)
	if err = fresh.Apply([]Record{{ID: "b", Revision: 1, Vector: []float64{3, 4}}}); err != nil {
		t.Fatal(err)
	}
	idx.mu.Lock()
	idx.replaceGraphLocked(fresh)
	idx.mu.Unlock()

	hits, err := idx.Search(Search{Vector: []float64{3, 4}, K: 1})
	if err != nil || len(hits) != 1 || hits[0].ID != "b" {
		t.Fatalf("replaced graph did not clear poison: hits=%+v err=%v", hits, err)
	}
	if _, err = idx.ExportState(); err != nil {
		t.Fatalf("ExportState still failed after replacement: %v", err)
	}
}

// P0-11: Superseded checkpoint objects are retired, Prune deletes RawKV graph
// entries and fence keys, and CollectObjects backs off exponentially & continues
// deleting remaining batch keys when one delete fails.
func TestP0CheckpointRetirementRawGraphPruneAndCollectBackoff(t *testing.T) {
	f, c, o := routedFixture(t)
	retentionCluster(f)
	enableReferences(f)
	raw := fakeGraphRaw{newFakeRawData()}
	f.c.rawGraph = raw
	f.c.leaseReads = true
	if _, err := c.cachedSearchRoutes(f.ctx, true); err != nil {
		t.Fatal(err)
	}
	g := f.services[0].graphReplica
	g.writer = testIndexWriterWithReplicaLease(g)
	p, err := f.c.Plan(f.ctx, g.journal.id)
	if err != nil {
		t.Fatal(err)
	}
	if err = g.refreshLease(f.ctx, p); err != nil {
		t.Fatal(err)
	}
	if err = f.services[0].Sync(f.ctx); err != nil {
		t.Fatal(err)
	}

	// Write record 1 -> commit to RawKV graph -> checkpoint 1.
	f.write(t, "r1", false)
	q1 := deliveryFor(t, f, o, 0)
	q1.verified = true
	if err = g.enqueue(f.ctx, q1); err != nil {
		t.Fatal(err)
	}
	if err = f.services[0].Sync(f.ctx); err != nil {
		t.Fatal(err)
	}
	cp1, err := g.checkpoint(f.ctx, f.services[0])
	if err != nil {
		t.Fatal(err)
	}
	// Write record 2 -> commit to RawKV graph -> checkpoint 2 (retires cp1).
	f.write(t, "r2", false)
	q2 := deliveryFor(t, f, o, 1)
	q2.verified = true
	if err = g.enqueue(f.ctx, q2); err != nil {
		t.Fatal(err)
	}
	if err = f.services[0].Sync(f.ctx); err != nil {
		t.Fatal(err)
	}
	cp2, err := g.checkpoint(f.ctx, f.services[0])
	if err != nil || cp2.Key == cp1.Key {
		t.Fatalf("expected distinct second checkpoint: cp1=%+v cp2=%+v err=%v", cp1, cp2, err)
	}

	// Verify cp1 is marked garbage with grace period > now, while cp2 is live.
	tx, _ := f.r.begin()
	var o1, o2 trackedObject
	if err = readJSON(f.ctx, tx, g.journal.objectKey(cp1), &o1); err != nil {
		t.Fatal(err)
	}
	if err = readJSON(f.ctx, tx, g.journal.objectKey(cp2), &o2); err != nil {
		t.Fatal(err)
	}
	now := txnMillis(tx)
	_ = tx.Rollback()
	if o1.State != "garbage" || o1.NextAttempt <= now {
		t.Fatalf("superseded checkpoint was not retired with grace period: %+v (now=%d)", o1, now)
	}
	if o2.State != "live" {
		t.Fatalf("current checkpoint is not live: %+v", o2)
	}

	// Verify RawKV graph entries exist before Prune and are physically deleted by Prune.
	raw.mu.Lock()
	beforeKeys := len(raw.data)
	raw.mu.Unlock()
	if beforeKeys == 0 {
		t.Fatal("expected raw graph entries before prune")
	}
	if _, err = g.journal.Prune(f.ctx, g.repo, LogBatchSize); err != nil {
		t.Fatal(err)
	}
	raw.mu.Lock()
	afterKeys := len(raw.data)
	raw.mu.Unlock()
	if afterKeys != 0 {
		t.Fatalf("expected all pruned RawKV graph entries to be deleted, remaining=%d", afterKeys)
	}

	// Verify CollectObjects continues deleting second key when first key fails,
	// and backs off exponentially across attempts.
	m1, err := g.saveBlob(f.ctx, deltaFormat, []byte("obj-1"))
	if err != nil {
		t.Fatal(err)
	}
	m2, err := g.saveBlob(f.ctx, deltaFormat, []byte("obj-2"))
	if err != nil {
		t.Fatal(err)
	}
	tx, _ = f.r.begin()
	for _, m := range []Manifest{m1, m2} {
		var o trackedObject
		_ = readJSON(f.ctx, tx, g.journal.objectKey(m), &o)
		o.Expires = 0
		_ = putJSON(tx, g.journal.objectKey(m), o)
	}
	if err = tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	failFirst := &failOneBlob{partitionBlobs: f.objects.Client.(*partitionBlobs), failKey: m1.Key}
	f.objects.Client = failFirst
	tx, _ = f.r.begin()
	nowBefore1 := txnMillis(tx)
	_ = tx.Rollback()
	err = g.journal.CollectObjects(f.ctx, g.repo, g.objects, 128)
	if !errors.Is(err, injected) {
		t.Fatalf("expected injected error for first key, got %v", err)
	}
	// m2 must still have been deleted despite m1 failing!
	if _, loadErr := f.objects.loadBytes(f.ctx, m2); loadErr == nil {
		t.Fatal("CollectObjects skipped deleting m2 after m1 failed")
	}
	// Verify Attempts incremented and second sweep backs off longer than 60s.
	tx, _ = f.r.begin()
	var after trackedObject
	_ = readJSON(f.ctx, tx, g.journal.objectKey(m1), &after)
	if after.Attempts != 1 || after.NextAttempt < nowBefore1+60000 {
		t.Fatalf("unexpected backoff after attempt 1: %+v (nowBefore1=%d)", after, nowBefore1)
	}
	after.NextAttempt = 0
	_ = putJSON(tx, g.journal.objectKey(m1), after)
	_ = tx.Commit(f.ctx)
	failFirst.failKey = ""
	tx, _ = f.r.begin()
	nowBefore2 := txnMillis(tx)
	_ = tx.Rollback()
	if err = g.journal.CollectObjects(f.ctx, g.repo, g.objects, 128); err != nil {
		t.Fatal(err)
	}
	tx, _ = f.r.begin()
	_ = readJSON(f.ctx, tx, g.journal.objectKey(m1), &after)
	_ = tx.Rollback()
	if after.Attempts != 2 || after.NextAttempt < nowBefore2+5*60*1000 {
		t.Fatalf("expected exponential backoff (>=5m) after attempt 2, got %+v (nowBefore2=%d)", after, nowBefore2)
	}
}

type failOneBlob struct {
	*partitionBlobs
	failKey string
}

func (b *failOneBlob) Delete(ctx context.Context, bucket, key string) error {
	if b.failKey != "" && key == b.failKey {
		return injected
	}
	return b.partitionBlobs.Delete(ctx, bucket, key)
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Optimization 1: drainRaw must coalesce multiple concurrently completed RawKV
// batches into a single Get(headKey) server-side fence check, and fence all of
// them if takeover occurred before that check.
func TestP0RawDrainCoalescesFenceAcrossConcurrentBatches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := newFakeRawData()
	probe := &rawSnapshotProbe{rawDataClient: client}
	store := newRawDataStore(probe, rawTestNamespace)
	repo, owner := rawTestRepo(0), rawTestOwner(0, 1)
	probe.headKey = string(store.shard(repo.Prefix).headKey())
	g := newMutationGroup(ctx, repo, &pipelineMetrics{}, string(owner.Partition))
	g.lease = &appendLease{owner: owner}
	confirmAppendGrant(t, g.lease, owner.Epoch, 1<<60, time.Minute)
	g.rawWriter = rawTestRecover(t, ctx, store, repo, owner)
	t.Cleanup(func() { cancel(); g.close() })

	probe.heads = 0
	entered := make(chan chan struct{}, 4)
	finished := make(chan struct{}, 4)
	client.beforeBatch = func(ctx context.Context, keys, _ [][]byte) (int, error) {
		rel := make(chan struct{})
		entered <- rel
		select {
		case <-rel:
			return len(keys), nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	client.afterBatch = func([][]byte) { finished <- struct{}{} }

	var results []<-chan error
	var releases []chan struct{}
	for n := 0; n < rawSmallWritesInFlight; n++ {
		results = append(results, submitRawWindow(ctx, g, fmt.Sprintf("s-%d", n), ""))
		releases = append(releases, receiveConsumer(t, entered))
	}
	for n := 0; n < mutationGroupRecords; n++ {
		results = append(results, submitRawWindow(ctx, g, fmt.Sprintf("b-%d", n), ""))
	}
	fullRelease := receiveConsumer(t, entered)

	// Let batch 1 and the full 32-record batch finish BatchPut while batch 0 is
	// still blocked, so all 3 batches are ready together when batch 0 completes.
	close(releases[1])
	receiveConsumer(t, finished)
	close(fullRelease)
	receiveConsumer(t, finished)
	// Allow goroutines to close their work.done channels before releasing batch 0.
	time.Sleep(15 * time.Millisecond)
	close(releases[0])
	receiveConsumer(t, finished)

	for _, done := range results {
		if err := receiveConsumer(t, done); err != nil {
			t.Fatal(err)
		}
	}
	if got := g.lease.head.Load(); got != uint64(len(results)) {
		t.Fatalf("expected head=%d, got %d", len(results), got)
	}
	if probe.heads != 1 {
		t.Fatalf("expected 1 coalesced headKey fence check across 3 concurrent batches, got %d", probe.heads)
	}

	// Now verify a takeover before verifyFence rejects the entire coalesced batch.
	client.beforeBatch = nil
	client.afterBatch = nil
	successorStore := newRawDataStore(client, rawTestNamespace)
	rawTestRecover(t, ctx, successorStore, repo, rawTestOwner(0, 2))
	_, err := g.mutate(ctx, "post-takeover", Mutation{RequestID: "post-takeover", Vector: []float64{1, 2}}, false)
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced after takeover, got %v", err)
	}
}

type countingBatchGetTx struct {
	transactionAPI
	batchGets int
	gets      int
}

func (c *countingBatchGetTx) Get(ctx context.Context, key []byte) ([]byte, error) {
	c.gets++
	return c.transactionAPI.Get(ctx, key)
}

func (c *countingBatchGetTx) BatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	c.batchGets++
	out := make(map[string][]byte, len(keys))
	for _, k := range keys {
		v, err := c.transactionAPI.Get(ctx, k)
		if err == nil {
			out[string(k)] = v
		}
	}
	return out, nil
}

// Optimization 2: Plain TxnKV guard verification must reuse the existing
// batchGet prefetch in mutateGroupOnce with zero additional Get RPCs.
func TestP0TxnKVGuardPiggybacksOnBatchGet(t *testing.T) {
	ctx := context.Background()
	repo, db := newFakeRepo()
	guardKey := repo.Prefix + "cluster/write-epochs/data-0000"
	db.data[guardKey] = []byte("1")

	var lastTx *countingBatchGetTx
	origBegin := repo.beginTxn
	repo.beginTxn = func() (transactionAPI, error) {
		tx, err := origBegin()
		if err != nil {
			return nil, err
		}
		lastTx = &countingBatchGetTx{transactionAPI: tx}
		return lastTx, nil
	}

	l := &appendLease{
		owner: Ownership{Partition: sourceID(0), Epoch: 1, Session: "s1"},
		guard: []byte(guardKey),
		token: []byte("1"),
	}
	confirmAppendGrant(t, l, 1, 1<<60, time.Minute)

	req := preparedRequest(t, repo, "k1", Mutation{RequestID: "r1", Vector: []float64{1, 2}}, false)
	if _, err := repo.appendGroup(ctx, []*mutationRequest{req}, l); err != nil {
		t.Fatal(err)
	}
	if lastTx == nil || lastTx.batchGets != 1 || lastTx.gets != 0 {
		t.Fatalf("expected 1 BatchGet and 0 standalone Get RPCs for guard check, got batchGets=%d gets=%d", lastTx.batchGets, lastTx.gets)
	}
}
