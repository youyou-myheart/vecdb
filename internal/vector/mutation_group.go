package vector

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	tikverr "github.com/tikv/client-go/v2/error"
)

const (
	mutationGroupRecords    = 32
	mutationGroupBytes      = 2 << 20
	maxMutationGroupRecords = 1024
	maxMutationGroupBytes   = 16 << 20
)

type BatchMutationItem struct {
	ID       string
	Mutation Mutation
	Deleted  bool
}

type BatchMutationResult struct {
	Record Record
	Err    error
}

type mutationResult struct {
	record Record
	err    error
}
type mutationRequest struct {
	preparedMutation
	ctx      context.Context
	admitted time.Time
	result   chan mutationResult
}

// Only local FStore WALs use a short, demand-driven group commit window.
// A single producer has a target of one and never starts a timer.
type localCoalescer struct {
	target     int
	maxRecords int
	maxBytes   int
	last       time.Time
}

const (
	localBatchWindow = 250 * time.Microsecond
	localBatchIdle   = 2 * time.Millisecond
)

func (c *localCoalescer) shouldWait(now time.Time, previous, queued, size int) bool {
	maxRec := c.maxRecords
	if maxRec <= 0 {
		maxRec = mutationGroupRecords
	}
	maxB := c.maxBytes
	if maxB <= 0 {
		maxB = mutationGroupBytes
	}
	if previous > 0 {
		c.target = min(previous+queued, maxRec)
		c.last = now
	}
	return queued > 0 && queued < c.target && size < maxB && now.Sub(c.last) < localBatchIdle
}

type mutationGroup struct {
	coalesce      *localCoalescer
	proofs        graphCommitProofs
	lease         *appendLease
	rawWriter     *rawShardWriter
	rawCtx        context.Context
	rawStop       context.CancelFunc
	ctx           context.Context
	repo          *Repository
	metrics       *pipelineMetrics
	partition     string
	onCommit      func()
	splitRejected func(error) bool
	maxRecords    int
	maxBytes      int
	mu            sync.Mutex
	queue         []*mutationRequest
	bytes         int
	running       bool
	closed        bool
	changed       chan struct{}
	wg            sync.WaitGroup

	dispatchWake chan<- struct{} // immutable after publishing this owner
}

func (b *mutationGroup) limitRecords() int {
	if b.maxRecords > 0 {
		return b.maxRecords
	}
	return mutationGroupRecords
}

func (b *mutationGroup) limitBytes() int {
	if b.maxBytes > 0 {
		return b.maxBytes
	}
	return mutationGroupBytes
}

func newMutationGroup(ctx context.Context, r *Repository, p *pipelineMetrics, partition string) *mutationGroup {
	return &mutationGroup{ctx: ctx, repo: r, metrics: p, partition: partition, changed: make(chan struct{})}
}

func (b *mutationGroup) signalLocked() {
	close(b.changed)
	b.changed = make(chan struct{})
}

func (b *mutationGroup) mutate(ctx context.Context, id string, m Mutation, deleted bool) (Record, error) {
	q, err := b.repo.prepareMutation(id, m, deleted)
	if err != nil {
		return Record{}, err
	}
	if b.repo.packed != nil {
		// The queued mutation can outlive the caller, and its accepted record
		// remains in the owner's view after the response.
		q.mutation.Vector = slices.Clone(m.Vector)
		q.mutation.Payload = maps.Clone(m.Payload)
		if m.ExpectedRevision != nil {
			revision := *m.ExpectedRevision
			q.mutation.ExpectedRevision = &revision
		}
	}
	// Admission bounds both count and encoded bytes. One oversized request can
	// run alone, preserving the existing single-request validation contract.
	for {
		b.mu.Lock()
		if b.closed || b.ctx.Err() != nil {
			b.mu.Unlock()
			if b.lease != nil {
				return Record{}, ErrFenced
			}
			return Record{}, context.Canceled
		}
		if b.lease != nil && !b.lease.InLeaderLease(nil) {
			b.mu.Unlock()
			return Record{}, ErrFenced
		}
		if err = ctx.Err(); err != nil {
			b.mu.Unlock()
			return Record{}, err
		}
		if len(b.queue) < b.limitRecords() && (len(b.queue) == 0 || b.bytes+q.size <= b.limitBytes()) {
			// A canceled caller may return while its shared commit is resolving.
			// The drainer must own all request data, including the CAS pointer.
			q.mutation.Vector = append([]float64(nil), m.Vector...)
			q.mutation.Payload = cloneRecord(Record{Payload: m.Payload}).Payload
			if m.ExpectedRevision != nil {
				n := *m.ExpectedRevision
				q.mutation.ExpectedRevision = &n
			}
			r := &mutationRequest{preparedMutation: q, ctx: ctx, admitted: time.Now(), result: make(chan mutationResult, 1)}
			if b.running {
				b.queue = append(b.queue, r)
				b.bytes += q.size
				if c := b.coalesce; c != nil && c.target > 1 && (len(b.queue) >= c.target || b.bytes >= b.limitBytes()) {
					b.signalLocked()
				} else if b.rawWriter != nil && (len(b.queue) == 1 || b.rawQueueFull()) {
					b.signalLocked()
				}
			} else {
				// The idle partition starts with this request. Requests
				// arriving while it runs go into the next batch.
				b.running = true
				b.wg.Add(1)
				if b.coalesce != nil {
					// Include already admitted peers in the very first commit.
					b.queue, b.bytes = []*mutationRequest{r}, q.size
					go b.drain(nil)
				} else if b.rawWriter == nil {
					go b.drain([]*mutationRequest{r})
				} else {
					if b.rawCtx == nil {
						b.rawCtx, b.rawStop = context.WithCancel(b.ctx)
					}
					go b.drainRaw(b.rawCtx, []*mutationRequest{r})
				}
			}
			b.mu.Unlock()
			select {
			case result := <-r.result:
				return result.record, result.err
			case <-ctx.Done():
				return Record{}, ctx.Err()
			case <-b.ctx.Done():
				return Record{}, b.ctx.Err()
			}
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return Record{}, ctx.Err()
		case <-b.ctx.Done():
			return Record{}, b.ctx.Err()
		}
	}
}

// mutateBatch enqueues a slice of items for the same partition with minimal lock
// contention, preserving per-item durability, idempotency, and CAS semantics.
func (b *mutationGroup) mutateBatch(ctx context.Context, items []BatchMutationItem) []BatchMutationResult {
	out := make([]BatchMutationResult, len(items))
	if len(items) == 0 {
		return out
	}
	type pendingItem struct {
		idx int
		req *mutationRequest
	}
	now := time.Now()
	pending := make([]pendingItem, 0, len(items))
	for i, item := range items {
		q, err := b.repo.prepareMutation(item.ID, item.Mutation, item.Deleted)
		if err != nil {
			out[i].Err = err
			continue
		}
		q.mutation.Vector = append([]float64(nil), item.Mutation.Vector...)
		q.mutation.Payload = cloneRecord(Record{Payload: item.Mutation.Payload}).Payload
		if item.Mutation.ExpectedRevision != nil {
			n := *item.Mutation.ExpectedRevision
			q.mutation.ExpectedRevision = &n
		}
		pending = append(pending, pendingItem{
			idx: i,
			req: &mutationRequest{
				preparedMutation: q,
				ctx:              ctx,
				admitted:         now,
				result:           make(chan mutationResult, 1),
			},
		})
	}
	if len(pending) == 0 {
		return out
	}

	maxRec := b.limitRecords()
	maxB := b.limitBytes()
	submitted := make([]pendingItem, 0, len(pending))
	pos := 0
	for pos < len(pending) {
		b.mu.Lock()
		if b.closed || b.ctx.Err() != nil {
			b.mu.Unlock()
			err := context.Canceled
			if b.lease != nil {
				err = ErrFenced
			}
			for ; pos < len(pending); pos++ {
				out[pending[pos].idx].Err = err
			}
			break
		}
		if b.lease != nil && !b.lease.InLeaderLease(nil) {
			b.mu.Unlock()
			for ; pos < len(pending); pos++ {
				out[pending[pos].idx].Err = ErrFenced
			}
			break
		}
		if err := ctx.Err(); err != nil {
			b.mu.Unlock()
			for ; pos < len(pending); pos++ {
				out[pending[pos].idx].Err = err
			}
			break
		}
		added := 0
		for pos < len(pending) {
			r := pending[pos].req
			if len(b.queue) >= maxRec || (len(b.queue) > 0 && b.bytes+r.size > maxB) {
				break
			}
			b.queue = append(b.queue, r)
			b.bytes += r.size
			submitted = append(submitted, pending[pos])
			pos++
			added++
		}
		if added > 0 {
			if b.running {
				if c := b.coalesce; c != nil && (len(b.queue) >= max(c.target, 1) || b.bytes >= maxB) {
					b.signalLocked()
				} else if b.rawWriter != nil && (len(b.queue) == added || b.rawQueueFull()) {
					b.signalLocked()
				}
			} else {
				b.running = true
				b.wg.Add(1)
				if b.coalesce != nil {
					go b.drain(nil)
				} else if b.rawWriter == nil {
					batch := b.queue
					b.queue, b.bytes = nil, 0
					go b.drain(batch)
				} else {
					if b.rawCtx == nil {
						b.rawCtx, b.rawStop = context.WithCancel(b.ctx)
					}
					batch := b.queue
					b.queue, b.bytes = nil, 0
					go b.drainRaw(b.rawCtx, batch)
				}
			}
			b.mu.Unlock()
			continue
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			for ; pos < len(pending); pos++ {
				out[pending[pos].idx].Err = ctx.Err()
			}
		case <-b.ctx.Done():
			for ; pos < len(pending); pos++ {
				out[pending[pos].idx].Err = b.ctx.Err()
			}
		}
	}

	for _, p := range submitted {
		select {
		case res := <-p.req.result:
			out[p.idx] = BatchMutationResult{Record: res.record, Err: res.err}
		case <-ctx.Done():
			out[p.idx].Err = ctx.Err()
		case <-b.ctx.Done():
			out[p.idx].Err = b.ctx.Err()
		}
	}
	return out
}

func (b *mutationGroup) close() {
	b.mu.Lock()
	b.closed = true
	if b.lease != nil {
		b.lease.StepDown()
	}
	if b.rawStop != nil {
		b.rawStop()
	}
	b.signalLocked()
	b.mu.Unlock()
	b.wg.Wait()
}

func (b *mutationGroup) drain(batch []*mutationRequest) {
	defer b.wg.Done()
	if batch == nil {
		batch = b.takeBatch(0)
	}
	for ; len(batch) != 0; batch = b.takeBatch(len(batch)) {
		active := batch[:0]
		for _, q := range batch {
			if err := q.ctx.Err(); err != nil {
				q.result <- mutationResult{err: err}
			} else {
				b.metrics.observe("data_group_queue", b.partition, time.Since(q.admitted), nil)
				active = append(active, q)
			}
		}
		if len(active) == 0 {
			continue
		}
		// One request's cancellation must not abort another request's commit.
		// Cluster shutdown cancels the group; unknown outcomes still require
		// retrying the same request ID, just like an ordinary mutation.
		ctx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
		measure := b.metrics.track("data_group_commit", b.partition)
		results, err := b.appendBatch(ctx, active)
		measure(&err)
		cancel()
		b.metrics.observeBatch("data_commit", b.partition, len(active), err)
		for n, q := range active {
			q.result <- results[n]
		}
		if b.onCommit != nil {
			// Also reconcile an uncertain commit, even if all callers canceled.
			b.onCommit()
		}
	}
}

func (b *mutationGroup) appendBatch(ctx context.Context, batch []*mutationRequest) ([]mutationResult, error) {
	results, err := b.repo.appendGroup(ctx, batch, b.lease)
	if err == nil || len(batch) == 1 || b.splitRejected == nil || !b.splitRejected(err) {
		return results, err
	}
	// An aggregate of independently atomic requests can exceed FMeta's RPC or
	// configured LogChunk capacity even when each request fits. The server has
	// explicitly rejected it before propose, so retry smaller ordered groups.
	// Unknown commits must never take this path.
	mid := len(batch) / 2
	left, err := b.appendBatch(ctx, batch[:mid])
	copy(results, left)
	if err != nil {
		for n := mid; n < len(results); n++ {
			results[n] = mutationResult{err: err}
		}
		return results, err
	}
	right, err := b.appendBatch(ctx, batch[mid:])
	copy(results[mid:], right)
	return results, err
}

func (b *mutationGroup) takeBatch(previous int) []*mutationRequest {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Count the previous senders plus arrivals during their commit. Wake
	// as soon as that target is reached. Later arrivals never reset the timer.
	if c := b.coalesce; c != nil && !b.closed && c.shouldWait(time.Now(), previous, len(b.queue), b.bytes) {
		changed := b.changed
		b.mu.Unlock()
		timer := time.NewTimer(localBatchWindow)
		select {
		case <-changed:
		case <-timer.C:
		case <-b.ctx.Done():
		}
		timer.Stop()
		b.mu.Lock()
	}
	batch := b.queue
	b.queue, b.bytes = nil, 0
	if len(batch) == 0 {
		b.running = false
	}
	b.signalLocked()
	return batch
}

func (r *Repository) mutateGroup(ctx context.Context, batch []*mutationRequest) ([]mutationResult, error) {
	return r.appendGroup(ctx, batch, nil)
}
func (r *Repository) appendGroup(ctx context.Context, batch []*mutationRequest, lease *appendLease) ([]mutationResult, error) {
	if r.packed != nil && lease != nil {
		return r.proposeDataBatch(ctx, batch, lease)
	}
	for attempt := 0; ; attempt++ {
		results, err := r.mutateGroupOnce(ctx, batch, lease)
		if !tikverr.IsErrWriteConflict(err) || attempt >= 15 {
			return results, err
		}
		if !waitIndexRetry(ctx, time.Duration(min(attempt+1, 10))*time.Millisecond) {
			results = make([]mutationResult, len(batch))
			for n := range results {
				results[n].err = ctx.Err()
			}
			return results, ctx.Err()
		}
	}
}

func (r *Repository) mutateGroupOnce(ctx context.Context, batch []*mutationRequest, lease *appendLease) (results []mutationResult, err error) {
	results = make([]mutationResult, len(batch))
	defer func() {
		if err != nil {
			for n := range results {
				results[n] = mutationResult{err: err}
			}
		}
	}()
	var epoch uint64
	if lease != nil && !lease.InLeaderLease(&epoch) {
		return results, ErrFenced
	}
	tx, err := r.begin()
	if err != nil {
		return results, err
	}
	defer tx.Rollback()
	var keys [][]byte
	if lease != nil {
		if _, err = lease.grantForTransaction(tx, epoch); err != nil {
			return results, err
		}
		if lease.needsGuardWrite(tx) {
			keys = append(keys, lease.guard)
		}
	} else {
		keys = append(keys, []byte(r.Prefix+"log-floor"))
	}
	for _, q := range batch {
		keys = append(keys, r.key("record", q.id), r.key("request", q.mutation.RequestID))
	}
	var tail appendCursor
	var values map[string][]byte
	if reader, ok := tx.(interface {
		batchGetWithTail(context.Context, *Repository, [][]byte) (map[string][]byte, uint64, error)
	}); ok && lease == nil {
		values, tail.lsn, err = reader.batchGetWithTail(ctx, r, keys)
		tail.known = true
	} else {
		values, err = batchGet(ctx, tx, keys)
	}
	if err != nil {
		return results, err
	}
	cached := prefetchedTransaction{transactionAPI: tx, values: values}
	changed := false
	if lease != nil {
		tail = appendCursor{lsn: lease.head.Load(), known: true}
	}
	for n, q := range batch {
		rec, wrote, e := r.mutateIn(ctx, cached, q.preparedMutation, &tail)
		if e != nil && !errors.Is(e, ErrConflict) {
			return results, e
		}
		results[n] = mutationResult{rec, e}
		changed = changed || wrote
	}
	if changed {
		if err = lease.commit(ctx, tx, values, epoch); err != nil {
			return results, err
		}
		if lease != nil {
			lease.head.Store(tail.lsn)
		}
	}
	return results, nil
}
