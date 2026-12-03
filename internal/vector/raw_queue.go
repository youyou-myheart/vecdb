package vector

import (
	"context"
	"errors"
	"sync"
	"time"

	"example.com/vector-storage/internal/shardlog"
)

const rawWritesInFlight = 16
const rawSmallWritesInFlight = 2

type rawPendingWrite struct {
	requests  []*mutationRequest
	results   []mutationResult
	batches   []mutationLogBatch
	required  []int
	confirmed int
	done      chan struct{}
	err       error
}

func (w *rawPendingWrite) ready() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

// One drainer resolves requests in admission order. Keep small writes to two
// outstanding batches so incoming requests can accumulate during storage IO.
// Full queues may use the rest of the window without waiting for a timer.
// A slot stays occupied until all earlier writes are confirmed:
// a completed suffix may contain revisions derived from an unconfirmed prefix.
func (b *mutationGroup) drainRaw(ctx context.Context, batch []*mutationRequest) {
	defer b.wg.Done()
	var writes sync.WaitGroup
	defer writes.Wait()
	pending := make([]*rawPendingWrite, 0, rawWritesInFlight)
	var epoch uint64
	if b.lease != nil {
		epoch = b.lease.owner.Epoch
	}
	for {
		if err := b.requireRawLease(ctx, epoch); err != nil {
			b.failRawWrites(err, batch, pending)
			return
		}
		if len(pending) > 0 && pending[0].ready() {
			// Coalesce one server-side RawKV fence check across the entire
			// contiguous ready prefix. Because every ready batch finished its
			// BatchPut before verifyFence starts, a single Get(headKey) proves
			// linearizability for all ready batches simultaneously.
			readyCount := 0
			needsFence := false
			for readyCount < len(pending) && pending[readyCount].ready() {
				if pending[readyCount].confirmed > 0 {
					needsFence = true
				}
				readyCount++
			}
			if needsFence {
				fenceCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				err := b.rawWriter.verifyFence(fenceCtx)
				cancel()
				if err != nil {
					b.failRawWrites(err, batch, pending)
					return
				}
			}
			for i := 0; i < readyCount; i++ {
				if err := b.confirmRawWrite(ctx, epoch, pending[i]); err != nil {
					b.failRawWrites(err, batch, pending[i:])
					return
				}
			}
			copy(pending, pending[readyCount:])
			for i := len(pending) - readyCount; i < len(pending); i++ {
				pending[i] = nil
			}
			pending = pending[:len(pending)-readyCount]
			continue
		}
		var queueChanged <-chan struct{}
		if len(pending) < rawWritesInFlight {
			if len(batch) == 0 {
				batch, queueChanged = b.takeRawBatch(len(pending) == 0, len(pending) >= rawSmallWritesInFlight)
			}
			if len(batch) > 0 {
				write, err := b.prepareRawWrite(batch)
				if err != nil {
					b.failRawWrites(err, write.requests, pending)
					return
				}
				batch = nil
				if write != nil {
					pending = append(pending, write)
					if len(write.batches) == 0 {
						close(write.done)
					} else {
						writes.Add(1)
						go func(work *rawPendingWrite) {
							defer writes.Done()
							b.writeRawBatch(ctx, work)
						}(write)
					}
				}
				continue
			}
			if len(pending) == 0 {
				return
			}
		}
		select {
		case <-ctx.Done():
		case <-queueChanged:
		case <-pending[0].done:
		}
	}
}

func (b *mutationGroup) rawQueueFull() bool {
	// Called under b.mu. A near-byte-limit batch should not wait for 32
	// records; the next request may be too large to enter the queue.
	return len(b.queue) >= mutationGroupRecords || b.bytes >= mutationGroupBytes/2
}

func (b *mutationGroup) takeRawBatch(idle, fullOnly bool) ([]*mutationRequest, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.queue) == 0 {
		if idle {
			b.running = false
		}
		return nil, b.changed
	}
	if fullOnly && !b.rawQueueFull() {
		return nil, b.changed
	}
	batch := b.queue
	b.queue, b.bytes = nil, 0
	b.signalLocked()
	return batch, nil
}

func (b *mutationGroup) requireRawLease(ctx context.Context, epoch uint64) error {
	var current uint64
	if b.lease == nil || !b.lease.InLeaderLease(&current) || current != epoch {
		return ErrFenced
	}
	return ctx.Err()
}

func (b *mutationGroup) prepareRawWrite(batch []*mutationRequest) (*rawPendingWrite, error) {
	active := batch[:0]
	for _, request := range batch {
		if err := request.ctx.Err(); err != nil {
			request.result <- mutationResult{err: err}
			continue
		}
		b.metrics.observe("data_group_queue", b.partition, time.Since(request.admitted), nil)
		active = append(active, request)
	}
	if len(active) == 0 {
		return nil, nil
	}
	work := &rawPendingWrite{
		requests: active,
		results:  make([]mutationResult, len(active)),
		required: make([]int, len(active)),
		done:     make(chan struct{}),
	}
	for i := range active {
		results, accepted, err := b.rawWriter.prepare(active[i : i+1])
		if err != nil {
			return work, err
		}
		if accepted.Number != 0 {
			work.batches = append(work.batches, accepted)
		}
		work.results[i] = results[0]
		// Even a duplicate or a revision conflict can depend on an earlier
		// request in this group. Only answer once that prefix is confirmed.
		work.required[i] = len(work.batches)
	}
	return work, nil
}

func (b *mutationGroup) writeRawBatch(ctx context.Context, work *rawPendingWrite) {
	defer close(work.done)
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	measure := b.metrics.track("data_group_commit", b.partition)
	group := shardlog.Open(&b.lease.Node, func(ctx context.Context, slots []mutationLogBatch) error {
		var err error
		work.confirmed, err = b.rawWriter.writeUnfenced(ctx, slots...)
		return err
	}, dataLogReader{repo: b.repo})
	work.err = logStorageError(group.Propose(callCtx, b.lease.owner.Epoch, work.batches))
	if errors.Is(work.err, ErrFenced) {
		work.confirmed = 0
	}
	measure(&work.err)
	b.metrics.observeBatch("data_commit", b.partition, len(work.requests), work.err)
}

func (b *mutationGroup) confirmRawWrite(ctx context.Context, epoch uint64, work *rawPendingWrite) error {
	if err := b.requireRawLease(ctx, epoch); err != nil {
		return err
	}
	if work.confirmed > 0 {
		if err := b.rawWriter.accept(work.batches[:work.confirmed]...); err != nil {
			return err
		}
		b.lease.head.Store(work.batches[work.confirmed-1].last())
	}
	answered := 0
	for i, request := range work.requests {
		if work.required[i] > work.confirmed {
			break
		}
		result := work.results[i]
		result.record = cloneRecord(result.record)
		request.result <- result
		answered++
	}
	work.requests = work.requests[answered:]
	if work.confirmed > 0 && b.onCommit != nil {
		b.onCommit()
	}
	return work.err
}

func (b *mutationGroup) failRawWrites(err error, batch []*mutationRequest, pending []*rawPendingWrite) {
	b.mu.Lock()
	if b.lease != nil {
		b.lease.StepDown()
		b.lease.uncertain.Store(true)
	}
	b.rawStop()
	b.closed = true
	queued := b.queue
	b.queue, b.bytes, b.running = nil, 0, false
	b.signalLocked()
	b.mu.Unlock()
	for _, work := range pending {
		fenceRawRequests(work.requests, err)
	}
	fenceRawRequests(batch, err)
	fenceRawRequests(queued, ErrFenced)
	if b.onCommit != nil {
		// Promptly reconcile a possibly durable prefix, including a lost reply.
		b.onCommit()
	}
}

func fenceRawRequests(batch []*mutationRequest, err error) {
	for _, request := range batch {
		request.result <- mutationResult{err: err}
	}
}
