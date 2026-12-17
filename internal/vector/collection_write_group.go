package vector

import (
	"context"
	"errors"
	"sync"
	"time"
)

const (
	collectionGroupMaxRecords = 256
	collectionGroupWindow     = 250 * time.Microsecond
	collectionGroupIdle       = 2 * time.Millisecond
)

type collectionMutReq struct {
	ctx      context.Context
	id       string
	mut      Mutation
	deleted  bool
	digest   string
	resultCh chan mutationResult
}

type collectionWriteGroup struct {
	mgr      *CollectionManager
	rt       *collectionRuntime
	mu       sync.Mutex
	queue    []*collectionMutReq
	running  bool
	closed   bool
	changed  chan struct{}
	target   int
	lastDone time.Time
	wg       sync.WaitGroup
}

func newCollectionWriteGroup(mgr *CollectionManager, rt *collectionRuntime) *collectionWriteGroup {
	return &collectionWriteGroup{
		mgr:     mgr,
		rt:      rt,
		changed: make(chan struct{}),
	}
}

func (g *collectionWriteGroup) signalLocked() {
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *collectionWriteGroup) close() {
	g.mu.Lock()
	g.closed = true
	g.signalLocked()
	g.mu.Unlock()
	g.wg.Wait()
}

func (g *collectionWriteGroup) submit(ctx context.Context, reqs []*collectionMutReq) {
	pos := 0
	for pos < len(reqs) {
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			for ; pos < len(reqs); pos++ {
				reqs[pos].resultCh <- mutationResult{err: errors.New("collection closed")}
			}
			return
		}
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			for ; pos < len(reqs); pos++ {
				reqs[pos].resultCh <- mutationResult{err: err}
			}
			return
		}
		added := 0
		for pos < len(reqs) && len(g.queue) < collectionGroupMaxRecords {
			g.queue = append(g.queue, reqs[pos])
			pos++
			added++
		}
		if added > 0 {
			if g.running {
				if g.target > 1 && len(g.queue) >= g.target {
					g.signalLocked()
				}
			} else {
				g.running = true
				g.wg.Add(1)
				go g.drain()
			}
			g.mu.Unlock()
			continue
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			for ; pos < len(reqs); pos++ {
				reqs[pos].resultCh <- mutationResult{err: ctx.Err()}
			}
			return
		}
	}
}

func (g *collectionWriteGroup) takeBatch(previous int) []*collectionMutReq {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	if previous > 0 {
		g.target = min(previous+len(g.queue), collectionGroupMaxRecords)
		g.lastDone = now
	}
	if !g.closed && len(g.queue) > 0 && len(g.queue) < g.target && now.Sub(g.lastDone) < collectionGroupIdle {
		changed := g.changed
		g.mu.Unlock()
		timer := time.NewTimer(collectionGroupWindow)
		select {
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
		g.mu.Lock()
	}
	batch := g.queue
	g.queue = nil
	if len(batch) == 0 {
		g.running = false
	}
	g.signalLocked()
	return batch
}

func (g *collectionWriteGroup) drain() {
	defer g.wg.Done()
	for batch := g.takeBatch(0); len(batch) > 0; batch = g.takeBatch(len(batch)) {
		active := batch[:0]
		for _, req := range batch {
			if err := req.ctx.Err(); err != nil {
				req.resultCh <- mutationResult{err: err}
			} else {
				active = append(active, req)
			}
		}
		if len(active) == 0 {
			continue
		}
		results := g.commitBatch(active)
		for i, req := range active {
			req.resultCh <- results[i]
		}
	}
}

func (g *collectionWriteGroup) commitBatch(batch []*collectionMutReq) []mutationResult {
	results := make([]mutationResult, len(batch))
	rt := g.rt
	rt.mu.Lock()
	defer rt.mu.Unlock()

	// Stage decisions against in-memory state + projected batch overlay so
	// multiple mutations in the same coalesced batch see sequential revisions
	// and idempotency receipts without partial commits on storage errors.
	projRecords := make(map[string]Record, len(batch))
	projReceipts := make(map[string]receipt, len(batch))
	type stagedWrite struct {
		idx       int
		lsn       uint64
		rec       Record
		old       Record
		requestID string
		digest    string
	}
	staged := make([]stagedWrite, 0, len(batch))
	nextLSN := rt.walLSN

	for i, req := range batch {
		if prev, ok := projReceipts[req.mut.RequestID]; ok {
			if prev.Digest != req.digest {
				results[i].err = ErrConflict
			} else {
				results[i].record = cloneRecord(prev.Record)
			}
			continue
		}
		if prev, ok := rt.receipts[req.mut.RequestID]; ok {
			if prev.Digest != req.digest {
				results[i].err = ErrConflict
			} else {
				results[i].record = cloneRecord(prev.Record)
			}
			continue
		}
		old, hasProj := projRecords[req.id]
		if !hasProj {
			old = rt.records[req.id]
		}
		if req.mut.ExpectedRevision != nil && *req.mut.ExpectedRevision != old.Revision {
			results[i].err = ErrConflict
			continue
		}
		rec := Record{
			ID:       req.id,
			Revision: old.Revision + 1,
			Deleted:  req.deleted,
			Payload:  clonePayload(req.mut.Payload),
		}
		if !req.deleted {
			rec.Vector = append([]float64(nil), req.mut.Vector...)
		}
		nextLSN++
		staged = append(staged, stagedWrite{
			idx:       i,
			lsn:       nextLSN,
			rec:       rec,
			old:       old,
			requestID: req.mut.RequestID,
			digest:    req.digest,
		})
		projRecords[req.id] = rec
		projReceipts[req.mut.RequestID] = receipt{Digest: req.digest, Record: rec}
		results[i].record = cloneRecord(rec)
	}

	if len(staged) == 0 {
		return results
	}

	if g.mgr.repo != nil {
		now := time.Now().UnixMilli()
		entries := make([]collectionWALEntry, len(staged))
		for i, st := range staged {
			entries[i] = collectionWALEntry{
				LSN:       st.lsn,
				Record:    st.rec,
				RequestID: st.requestID,
				Digest:    st.digest,
				CreatedMS: now,
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err := g.mgr.persistMutationWALBatch(ctx, rt.meta, entries)
		cancel()
		if err != nil {
			for _, st := range staged {
				results[st.idx] = mutationResult{err: err}
			}
			return results
		}
	}

	recs := make([]Record, len(staged))
	for i, st := range staged {
		recs[i] = st.rec
	}
	if err := rt.index.Apply(recs); err != nil {
		for _, st := range staged {
			results[st.idx] = mutationResult{err: err}
		}
		return results
	}

	for _, st := range staged {
		wasLive := st.old.Revision > 0 && !st.old.Deleted
		if wasLive && st.rec.Deleted {
			rt.liveCount--
			rt.estBytes -= rt.bytesPerEl
		} else if !wasLive && !st.rec.Deleted {
			rt.liveCount++
			rt.estBytes += rt.bytesPerEl
		}
		rt.records[st.rec.ID] = cloneRecord(st.rec)
		rt.receipts[st.requestID] = receipt{Digest: st.digest, Record: cloneRecord(st.rec)}
	}
	rt.walLSN = nextLSN
	return results
}
