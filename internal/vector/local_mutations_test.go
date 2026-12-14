package vector

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tikverr "github.com/tikv/client-go/v2/error"
)

func TestLocalMutationsSharedViewsDrainBeforeClose(t *testing.T) {
	r, db := newFakeRepo()
	groups := &localMutationGroups{}
	r.localMutations = groups
	other := *r
	begin := r.beginTxn
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); groups.close() })
	var once sync.Once
	r.beginTxn = func() (transactionAPI, error) {
		tx, e := begin()
		return gatedMutationTx{tx, &once, entered, release}, e
	}
	other.beginTxn = r.beginTxn
	var backendClosed atomic.Bool
	r.closeBackend = func() error { groups.close(); backendClosed.Store(true); return nil }
	call := func(repo *Repository, ctx context.Context, id string) <-chan mutationResult {
		out := make(chan mutationResult, 1)
		go func() {
			rec, err := repo.Mutate(ctx, id, Mutation{RequestID: id, Vector: []float64{1, 2}}, false)
			out <- mutationResult{rec, err}
		}()
		return out
	}
	first := call(r, context.Background(), "first")
	receiveConsumer(t, entered)
	group, err := groups.group(&other)
	if err != nil {
		t.Fatal(err)
	}
	original, _ := groups.group(r)
	if original != group {
		t.Fatal("repository copy allocated a second WAL drainer")
	}
	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	canceled := call(&other, cancelCtx, "canceled")
	pending := make([]<-chan mutationResult, 12)
	for n := range pending {
		pending[n] = call(&other, context.Background(), fmt.Sprint(n))
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		group.mu.Lock()
		queued := len(group.queue)
		group.mu.Unlock()
		if queued == 13 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("requests did not queue", queued)
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if got := receiveConsumer(t, canceled); !errors.Is(got.err, context.Canceled) {
		t.Fatal(got)
	}
	closed := make(chan error, 1)
	go func() { closed <- r.Close() }()
	for {
		groups.mu.Lock()
		stopped := groups.closed
		groups.mu.Unlock()
		if stopped {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("close did not stop admission")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err = r.Mutate(context.Background(), "late", Mutation{RequestID: "late", Vector: []float64{1, 2}}, false); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if backendClosed.Load() {
		t.Fatal("closed SDK before accepted batch finished")
	}
	unblock()
	if got := receiveConsumer(t, first); got.err != nil {
		t.Fatal(got)
	}
	for _, out := range pending {
		if got := receiveConsumer(t, out); got.err != nil || got.record.Revision != 1 {
			t.Fatal(got)
		}
	}
	if err = receiveConsumer(t, closed); err != nil || !backendClosed.Load() {
		t.Fatal(err)
	}
	if db.commits != 2 {
		t.Fatal("ordinary mutations did not coalesce", db.commits)
	}
	if _, err = r.Get(context.Background(), "canceled"); !errors.Is(err, ErrNotFound) {
		t.Fatal("canceled queued mutation persisted", err)
	}
	events, err := r.ReadEvents(context.Background(), 0, 0, 256)
	if err != nil || events.Head != 13 || len(events.Events) != 13 {
		t.Fatal(events, err)
	}
}

func TestLocalMutationsKeepDistinctWALViews(t *testing.T) {
	r, _ := newFakeRepo()
	groups := &localMutationGroups{}
	defer groups.close()
	a, err := groups.group(r)
	if err != nil {
		t.Fatal(err)
	}
	other := *r
	other.Prefix += "partition/"
	b, err := groups.group(&other)
	if err != nil {
		t.Fatal(err)
	}
	if a == b || a.repo.Prefix == b.repo.Prefix {
		t.Fatal("different WALs shared one repository view")
	}
}

type onceConflictingTx struct {
	transactionAPI
	conflict *atomic.Bool
}

func (t onceConflictingTx) Commit(ctx context.Context) error {
	if t.conflict.CompareAndSwap(true, false) {
		return indexWriteConflict()
	}
	return t.transactionAPI.Commit(ctx)
}
func TestDefiniteStorageConflictRetriesButUnknownCommitDoesNot(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprint(grouped), func(t *testing.T) {
			r, db := newFakeRepo()
			begin := r.beginTxn
			var conflict atomic.Bool
			conflict.Store(true)
			r.beginTxn = func() (transactionAPI, error) { tx, e := begin(); return onceConflictingTx{tx, &conflict}, e }
			if grouped {
				r.localMutations = &localMutationGroups{}
				defer r.localMutations.close()
			}
			m := Mutation{RequestID: "once", Vector: []float64{1, 2}}
			got, err := r.Mutate(context.Background(), "id", m, false)
			if err != nil || got.Revision != 1 || db.commits != 1 {
				t.Fatal(got, err, db.commits)
			}
			db.commitErr = injected
			db.committedDespiteError = true
			m.RequestID = "unknown"
			if _, err = r.Mutate(context.Background(), "id", m, false); err == nil || !strings.Contains(err.Error(), "commit not confirmed") {
				t.Fatal(err)
			}
			if db.commits != 2 {
				t.Fatal("retried an ambiguous commit", db.commits)
			}
			db.commitErr = nil
			db.committedDespiteError = false
			got, err = r.Mutate(context.Background(), "id", m, false)
			if err != nil || got.Revision != 2 || db.commits != 2 {
				t.Fatal("receipt replay changed result", got, err, db.commits)
			}
		})
	}
	r, db := newFakeRepo()
	db.commitErr = indexWriteConflict()
	_, err := r.mutateOnce(context.Background(), "id", Mutation{RequestID: "reject", Vector: []float64{1, 2}}, false)
	if !tikverr.IsErrWriteConflict(err) || strings.Contains(err.Error(), "not confirmed") {
		t.Fatal("definite CAS rejection labeled unknown", err)
	}
}

type capacityMutationTx struct {
	transactionAPI
	sets     int
	rejected error
}

func (t *capacityMutationTx) Set(k, v []byte) error {
	t.sets++
	return t.transactionAPI.Set(k, v)
}
func (t *capacityMutationTx) Commit(ctx context.Context) error {
	if t.sets > 3 {
		return t.rejected
	}
	return t.transactionAPI.Commit(ctx)
}
func TestLocalMutationSplitOnlyDefiniteSizeRejection(t *testing.T) {
	rejected := errors.New("pre-proposal capacity rejection")
	for _, unknown := range []bool{false, true} {
		t.Run(fmt.Sprint(unknown), func(t *testing.T) {
			r, db := newFakeRepo()
			if unknown {
				db.commitErr, db.committedDespiteError = injected, true
			} else {
				begin := r.beginTxn
				r.beginTxn = func() (transactionAPI, error) {
					tx, err := begin()
					return &capacityMutationTx{transactionAPI: tx, rejected: rejected}, err
				}
			}
			group := newMutationGroup(context.Background(), r, &pipelineMetrics{}, r.Prefix)
			group.splitRejected = func(err error) bool { return errors.Is(err, rejected) }
			var batch []*mutationRequest
			for i := 0; i < 4; i++ {
				id := fmt.Sprint(i)
				batch = append(batch, preparedRequest(t, r, id, Mutation{RequestID: id, Vector: []float64{float64(i), 2}}, false))
			}
			results, err := group.appendBatch(context.Background(), batch)
			if unknown {
				if !errors.Is(err, injected) || db.commits != 1 {
					t.Fatal("replayed unknown aggregate", err, db.commits)
				}
			} else {
				if err != nil || db.commits != 4 {
					t.Fatal(err, db.commits)
				}
				for _, result := range results {
					if result.err != nil || result.record.Revision != 1 {
						t.Fatal(result)
					}
				}
			}
			events, err := r.ReadEvents(context.Background(), 0, 0, 16)
			if err != nil || events.Head != 4 || len(events.Events) != 4 {
				t.Fatal(events, err)
			}
		})
	}
}

func TestLocalCoalescingDemandAndBounds(t *testing.T) {
	now := time.Now()
	var c localCoalescer
	if c.shouldWait(now, 0, 1, 10) || c.shouldWait(now, 1, 0, 0) || c.shouldWait(now, 0, 1, 10) {
		t.Fatal("single producer should commit without a timer")
	}
	if !c.shouldWait(now, 5, 3, 30) || c.target != 8 {
		t.Fatal("missed concurrent demand", c)
	}
	if c.shouldWait(now, 0, 8, 80) || c.shouldWait(now, 0, 2, mutationGroupBytes) ||
		c.shouldWait(now.Add(localBatchIdle), 0, 1, 10) {
		t.Fatal("full or idle queues should flush immediately")
	}
	if c.shouldWait(now, 32, 32, 4096) || c.target != mutationGroupRecords {
		t.Fatal("batch target exceeded admission limit")
	}
	if c.shouldWait(now, 1, 0, 0) || c.target != 1 {
		t.Fatal("stale pressure estimate retained after demand dropped")
	}
}

func TestLocalFirstBatchPreservesFIFOAndReceipts(t *testing.T) {
	r, db := newFakeRepo()
	groups := &localMutationGroups{}
	defer groups.close()
	g, err := groups.group(r)
	if err != nil {
		t.Fatal(err)
	}
	// Schedule the drainer after all producers have been admitted.
	zero, one := uint64(0), uint64(1)
	first := Mutation{RequestID: "initial", Vector: []float64{1, 2}, ExpectedRevision: &zero}
	second := Mutation{RequestID: "next", Vector: []float64{3, 4}, ExpectedRevision: &one}
	var requests []*mutationRequest
	for _, m := range []Mutation{first, second, first} {
		q := preparedRequest(t, r, "same", m, false)
		q.result = make(chan mutationResult, 1)
		q.admitted = time.Now()
		requests = append(requests, q)
		g.bytes += q.size
	}
	g.queue = append([]*mutationRequest{}, requests...)
	g.running = true
	g.wg.Add(1)
	g.drain(nil)
	for i, q := range requests {
		got := <-q.result
		if got.err != nil || got.record.Revision != []uint64{1, 2, 1}[i] {
			t.Fatal("coalesced mutation lost ordering or receipt", i, got)
		}
	}
	if db.commits != 1 || g.running || g.bytes != 0 || len(g.queue) != 0 {
		t.Fatal("first batch not committed and drained exactly once", db.commits)
	}
}
