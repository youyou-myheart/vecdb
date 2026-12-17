package blobstate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"time"

	"github.com/google/uuid"
)

// Triggering a checkpoint never serializes the state in a request goroutine.
// The cut records a frame-boundary offset and clones two COW trees, with no I/O.
func (n *Node) maybeCheckpoint(e *engine) {
	if e.checkpointing || e.sinceSnapshot < n.checkpointBytes || time.Now().Before(e.nextCheckpoint) {
		return
	}
	e.checkpointing = true
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		e.checkpointing = false
		return
	}
	n.wg.Add(1)
	n.mu.Unlock()
	go func() {
		defer n.wg.Done()
		err := n.checkpoint(n.ctx, e)
		e.mu.Lock()
		e.checkpointing = false
		if err != nil {
			e.nextCheckpoint = time.Now().Add(30 * time.Second)
		}
		e.mu.Unlock()
		if err != nil && n.ctx.Err() == nil {
			log.Printf("Blob state checkpoint failed for %q: %v", e.domain, err)
		}
	}()
}

func (n *Node) checkpoint(ctx context.Context, e *engine) error {
	started := time.Now()
	defer func() {
		if elapsed := time.Since(started); elapsed >= time.Second {
			log.Printf("Blob state checkpoint took %v", elapsed)
		}
	}()
	e.mu.Lock()
	if e.poisoned.Load() {
		e.mu.Unlock()
		return errStale
	}
	cut, cutOffset, base := e.writer.ID(), e.bytes, e.version
	oldRaw, capturedBytes := bytes.Clone(e.raw), e.sinceSnapshot
	// Copy only segment IDs. The cut and any rotations after the cut remain
	// reachable, even if new writes arrive during the snapshot upload.
	garbage := make([]uint64, 0, len(e.live)+len(e.retired))
	for id := range e.live {
		if id != cut {
			garbage = append(garbage, id)
		}
	}
	for id := range e.retired {
		garbage = append(garbage, id)
	}
	tree := e.state.Clone()
	receipts := e.receipts.Clone()
	e.mu.Unlock()
	w, err := n.candidate(ctx, e.term, e.domain, "checkpoint")
	if err != nil {
		return err
	}
	defer w.Release(context.Background())
	discard := true
	defer func() {
		if discard {
			w.finish(true)
		}
	}()
	write := func(f frame) error {
		b, err := encode(f)
		if err != nil {
			return err
		}
		return w.Append(ctx, b)
	}
	if err = write(frame{Kind: 1, Revision: base}); err != nil {
		return err
	}
	batch := frame{Kind: 4}
	size := 0
	flush := func() bool {
		if len(batch.Mutations) == 0 {
			return true
		}
		err = write(batch)
		batch = frame{Kind: 4}
		size = 0
		return err == nil
	}
	tree.Ascend(func(v item) bool {
		batch.Mutations = append(batch.Mutations, Mutation{Key: v.key, Value: v.value})
		size += len(v.key) + len(v.value)
		if size >= 256<<10 {
			return flush()
		}
		return true
	})
	if err != nil {
		return err
	}
	if !flush() {
		return err
	}
	// Receipt batches are bounded too; a single large snapshot is never one RPC.
	rb := make(map[string]Receipt)
	cutoff := time.Now().UnixMilli() - receiptTTL.Milliseconds()
	var expired []string
	receipts.Ascend(func(v receiptItem) bool {
		if v.value.WrittenMS <= cutoff {
			expired = append(expired, v.key)
			return true
		}
		rb[v.key] = v.value
		if len(rb) == 512 {
			err = write(frame{Kind: 4, Receipts: rb})
			rb = make(map[string]Receipt)
		}
		return err == nil
	})
	if err != nil {
		return err
	}

	if len(rb) > 0 {
		if err = write(frame{Kind: 4, Receipts: rb}); err != nil {
			return err
		}
	}
	if err = write(frame{Kind: 5, Revision: base}); err != nil {
		return err
	}
	if err = w.Close(ctx); err != nil {
		return err
	}
	for start := 0; start < len(expired); start += 256 {
		e.mu.Lock()
		for _, key := range expired[start:min(start+256, len(expired))] {
			if v, ok := e.receipts.Get(receiptItem{key: key}); ok && v.value.WrittenMS <= cutoff {
				e.receipts.Delete(receiptItem{key: key})
			}
		}
		e.mu.Unlock()
	}
	// Prepare the new root outside the online append lock. All post-cut
	// segments remain reachable from cut, including rotations during this I/O.
	headerFrame := frame{Kind: 1, Previous: cut, PreviousOffset: cutOffset, Snapshot: w.ID(), Garbage: garbage}
	next, header, err := n.initialized(ctx, e.term, e.domain, "journal", headerFrame)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if discard {
			next.finish(true)
		}
		if !ok {
			_ = next.Release(context.Background())
		}
	}()
	published := false
	defer func() {
		if published {
			next.finish(false)
			w.finish(false)
		}
	}()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.poisoned.Load() || !bytes.Equal(e.raw, oldRaw) {
		return errStale
	}
	r := Root{Format: 1, Epoch: uuid.NewString(), Owner: n.id, Address: n.address, Blob: next.ID()}
	raw, _ := json.Marshal(r)
	// An ambiguous result could have published both Blobs.
	discard = false
	matched, err := n.publish(ctx, e.term, e.domain, oldRaw, raw)
	if err != nil || !matched {
		discard = err == nil
		e.poisoned.Store(true)
		if err != nil {
			return err
		}
		return errStale
	}
	// Cleanup happens after releasing e.mu; the durable root owns both IDs.
	published = true
	e.checkpoints.Add(1)
	if err = e.writer.Close(ctx); err != nil {
		e.poisoned.Store(true)
		return err
	}
	_ = e.writer.Release(context.Background())
	e.root = r
	for _, id := range garbage {
		if e.live[id] {
			delete(e.live, id)
			e.retired[id] = true
		}
	}
	e.live[w.ID()] = true
	e.live[next.ID()] = true
	e.raw = raw
	e.writer = next
	e.bytes = uint64(len(header))
	e.sinceSnapshot -= capturedBytes
	ok = true
	// Persist the retry list in the new root. GC errors never invalidate a
	// committed checkpoint; a future recovery/checkpoint retries these IDs.
	n.gc(e)
	return nil
}

func (n *Node) restore(ctx context.Context, e *engine, id uint64) error {
	r, err := n.storage.Seal(ctx, id)
	if err != nil {
		return err
	}
	defer r.Close()
	h, err := decodeFrame(r)
	if err != nil || h.Kind != 1 {
		return ErrCorrupt
	}
	e.state = newTree()
	e.version = h.Revision
	e.receipts = newReceipts()
	last := ""
	haveLast := false
	for {
		f, err := decodeFrame(r)
		if err != nil {
			return ErrCorrupt
		}
		if f.Kind == 5 {
			if f.Revision != h.Revision {
				return ErrCorrupt
			}
			var tail [1]byte
			if count, end := r.Read(tail[:]); count != 0 || end != io.EOF {
				return ErrCorrupt
			}
			return nil
		}
		if f.Kind != 4 {
			return ErrCorrupt
		}
		for _, m := range f.Mutations {
			if m.Delete || (haveLast && m.Key <= last) {
				return ErrCorrupt
			}
			last = m.Key
			haveLast = true
			e.state.ReplaceOrInsert(item{m.Key, m.Value})
		}
		for key, value := range f.Receipts {
			if _, exists := e.receipts.Get(receiptItem{key: key}); exists || value.Revision > h.Revision {
				return ErrCorrupt
			}
			e.receipts.ReplaceOrInsert(receiptItem{key, value})
		}
	}
}

// Called with the engine locked (or before it is published). At most one
// worker drains a domain. Failed deletes remain in the next root for retry.
func (n *Node) gc(e *engine) {
	if e.gcRunning || len(e.retired) == 0 {
		return
	}
	if n.enter() != nil {
		return
	}
	e.gcRunning = true
	go func() {
		defer n.wg.Done()
		attempted := make(map[uint64]bool)
		for {
			e.mu.Lock()
			ids := make([]uint64, 0, len(e.retired))
			for id := range e.retired {
				if !attempted[id] {
					ids = append(ids, id)
				}
			}
			if len(ids) == 0 || n.ctx.Err() != nil {
				e.gcRunning = false
				e.mu.Unlock()
				return
			}
			e.mu.Unlock()
			for _, id := range ids {
				if n.ctx.Err() != nil {
					break
				}
				attempted[id] = true
				ctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
				err := n.storage.Delete(ctx, id)
				cancel()
				if err == nil {
					e.mu.Lock()
					delete(e.retired, id)
					e.mu.Unlock()
				} else if n.ctx.Err() == nil {
					log.Printf("Blob state GC deferred for %d: %v", id, err)
				}
			}
		}
	}()
}

// Checkpoint runs the same operation on demand, primarily for admin/tests.
func (n *Node) Checkpoint(ctx context.Context, domain string) error {
	if err := n.enter(); err != nil {
		return err
	}
	defer n.wg.Done()
	s, err := n.getSlot(domain)
	if err != nil {
		return err
	}
	s.mu.Lock()
	e, recovering := s.engine, s.recovering
	s.mu.Unlock()
	if recovering != nil {
		return errRecovering
	}
	if e == nil {
		return errors.New("checkpoint requires a local active writer")
	}
	e.mu.Lock()
	if e.checkpointing {
		e.mu.Unlock()
		return errors.New("checkpoint already running")
	}
	e.checkpointing = true
	e.mu.Unlock()
	defer func() { e.mu.Lock(); e.checkpointing = false; e.mu.Unlock() }()
	return n.checkpoint(ctx, e)
}
