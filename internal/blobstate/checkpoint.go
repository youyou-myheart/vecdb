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
	e.mu.Lock()
	if e.poisoned {
		e.mu.Unlock()
		return errStale
	}
	cut, cutOffset, base := e.writer.ID(), e.bytes, e.version
	oldRoot, oldRaw, oldHeader := e.root, bytes.Clone(e.raw), e.header
	tree := e.state.Clone()
	receipts := e.receipts.Clone()
	e.mu.Unlock()
	w, err := n.storage.Create(ctx, "checkpoint/"+uuid.NewString())
	if err != nil {
		return err
	}
	defer w.Release(context.Background())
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
	var garbage []uint64
	if oldRoot.Blob == cut {
		garbage, err = n.prefix(ctx, oldHeader.Previous, oldHeader.PreviousOffset, 0)
		if oldHeader.Snapshot != 0 {
			garbage = append(garbage, oldHeader.Snapshot)
		}
		for _, id := range oldHeader.Garbage {
			if n.storage.Delete(ctx, id) != nil {
				garbage = append(garbage, id)
			}
		}
	} else {
		garbage, err = n.prefix(ctx, oldRoot.Blob, 0, cut)
	}
	if err != nil {
		return err
	}
	// Publish a new writer epoch only after the immutable checkpoint is durable.
	// Its recovery starts at the cut segment, so retired prefixes are unreachable.
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.poisoned || !bytes.Equal(e.raw, oldRaw) {
		return errStale
	}
	next, err := n.storage.Create(ctx, "journal/"+uuid.NewString())
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = next.Release(context.Background())
		}
	}()
	headerFrame := frame{Kind: 1, Previous: cut, PreviousOffset: cutOffset, Snapshot: w.ID(), Garbage: garbage}
	header, err := encode(headerFrame)
	if err != nil {
		return err
	}
	if err = next.Append(ctx, header); err != nil {
		return err
	}
	r := Root{Format: 1, Epoch: uuid.NewString(), Owner: n.id, Address: n.address, Blob: next.ID()}
	raw, _ := json.Marshal(r)
	// Find the domain from the engine, stored at acquisition; do not use a map
	// scan while holding the engine lock (that reverses Close's lock ordering).
	matched, err := n.storage.CAS(ctx, e.domain, oldRaw, raw, uuid.NewString())
	if err != nil || !matched {
		e.poisoned = true
		if err != nil {
			return err
		}
		return errStale
	}
	if err = e.writer.Close(ctx); err != nil {
		e.poisoned = true
		return err
	}
	_ = e.writer.Release(context.Background())
	e.root = r
	e.header = headerFrame
	e.raw = raw
	e.writer = next
	e.bytes = uint64(len(header))
	e.sinceSnapshot = 0
	ok = true
	// Persist the retry list in the new root. GC errors never invalidate a
	// committed checkpoint; a future recovery/checkpoint retries these IDs.
	n.gc(garbage)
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

func (n *Node) prefix(ctx context.Context, id, offset, stop uint64) ([]uint64, error) {
	seen := make(map[uint64]bool)
	var out []uint64
	var walk func(uint64, uint64) error
	walk = func(id, offset uint64) error {
		if id == 0 {
			return nil
		}
		if seen[id] {
			return ErrCorrupt
		}
		seen[id] = true
		// The cut Blob can still be receiving online writes. Its header was
		// captured at root creation; obtain only dependencies from the root
		// metadata rather than sealing the active cut here.
		if id == stop {
			return nil
		}
		r, err := n.storage.Seal(ctx, id)
		if err != nil {
			return err
		}
		defer r.Close()
		reader := &countedReader{Reader: r}
		h, err := decodeFrame(reader)
		if err != nil || h.Kind != 1 {
			return ErrCorrupt
		}
		out = append(out, id)
		if offset == 0 && h.Snapshot != 0 {
			out = append(out, h.Snapshot)
		}
		for _, retired := range h.Garbage {
			// Already retired by a previous published checkpoint. Resolve its
			// retry list now so successful historical GC IDs do not grow forever.
			if err := n.storage.Delete(ctx, retired); err != nil {
				out = append(out, retired)
			}
		}
		if offset == 0 {
			if err = walk(h.Previous, h.PreviousOffset); err != nil {
				return err
			}
		} else {
			if offset < reader.count {
				return ErrCorrupt
			}
			if _, err = io.CopyN(io.Discard, reader, int64(offset-reader.count)); err != nil {
				return ErrCorrupt
			}
		}
		for {
			f, err := decodeFrame(reader)
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			if err != nil {
				return err
			}
			if f.Kind == 3 {
				return walk(f.Next, 0)
			}
			if f.Kind != 2 {
				return ErrCorrupt
			}
		}
	}
	if err := walk(id, offset); err != nil {
		return nil, err
	}
	unique := make(map[uint64]bool)
	dst := out[:0]
	for _, id := range out {
		if !unique[id] {
			unique[id] = true
			dst = append(dst, id)
		}
	}
	return dst, nil
}
func (n *Node) gc(ids []uint64) {
	// Bounded background work, with shutdown cancellation and admission tracked
	// by Node. The list remains in the immutable root if deletion is interrupted.
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.wg.Add(1)
	n.mu.Unlock()
	go func() {
		defer n.wg.Done()
		for _, id := range ids {
			ctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
			_ = n.storage.Delete(ctx, id)
			cancel()
			if n.ctx.Err() != nil {
				return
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
	e := s.engine
	s.mu.Unlock()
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
