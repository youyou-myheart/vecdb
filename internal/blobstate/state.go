package blobstate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/btree"
)

type Root struct {
	Format                int
	Epoch, Owner, Address string
	Blob                  uint64
}
type Writer interface {
	ID() uint64
	Append(context.Context, []byte) error
	Close(context.Context) error
	Release(context.Context) error
}
type Storage interface {
	Root(context.Context, string) ([]byte, error)
	// CAS is used exclusively to install a new writer epoch, including the
	// checkpoint epoch transition. A nil previous root must reject legacy data.
	CAS(context.Context, string, []byte, []byte, string) (bool, error)
	Create(context.Context, string) (Writer, error)
	// Seal persists the closing flag BEFORE freezing all extents: a stale SDK
	// must not allocate another chunk after takeover has observed the last one.
	Seal(context.Context, uint64) (io.ReadCloser, error)
	Delete(context.Context, uint64) error
}

type Request struct {
	ForwardTo         Term // routing only, never part of the persisted mutation or dedup key
	Domain            string
	Op                string // read, get, window, commit
	Expected          bool
	Revision          uint64
	Start, End, After string
	Limit             int
	Reverse           bool
	ID                string
	Mutations         []Mutation
	Compares          []Compare
	Keys              []string
	// A window reads the last key of [TailStart, TailEnd), point values
	// and an optional bounded forward scan at one revision.
	TailStart, TailEnd string
}
type Response struct {
	Revision uint64
	Rows     []Row
	Points   []Row
	TailKey  string
	More     bool
	Matched  bool
	Failed   uint32
}

const receiptTTL = 24 * time.Hour

type receiptItem struct {
	key   string
	value Receipt
}

func newReceipts() *btree.BTreeG[receiptItem] {
	return btree.NewG(32, func(a, b receiptItem) bool { return a.key < b.key })
}

type item struct {
	key   string
	value []byte
}

func newTree() *btree.BTreeG[item] {
	return btree.NewG(32, func(a, b item) bool { return a.key < b.key })
}

type engine struct {
	term      Term
	mu        sync.RWMutex
	domain    string
	root      Root
	live      map[uint64]bool // all segments and snapshot reachable from this epoch
	retired   map[uint64]bool // published GC work not yet confirmed
	gcRunning bool
	raw       []byte
	writer    Writer
	bytes     uint64
	state     *btree.BTreeG[item]
	version   uint64
	receipts  *btree.BTreeG[receiptItem]
	poisoned  atomic.Bool // monotonic, can reject an engine before taking mu
	// One background checkpoint per domain. The immutable COW tree is read by
	// its worker, while online writes modify the new tree. Deletes cannot revive
	// an older value: the clone owns its old version; subsequent logs carry DEL.
	checkpointing    bool
	sinceSnapshot    uint64
	nextCheckpoint   time.Time
	appends          atomic.Uint64
	appendErrors     atomic.Uint64
	appendBytes      atomic.Uint64
	appendDurationNS atomic.Uint64
	rotations        atomic.Uint64
	checkpoints      atomic.Uint64
}

func (e *engine) apply(f frame) error {
	if f.Revision != e.version+1 {
		return fmt.Errorf("%w: non-contiguous revision %d after %d", ErrCorrupt, f.Revision, e.version)
	}
	if f.RequestID == "" {
		return ErrCorrupt
	}
	if old, ok := e.receipts.Get(receiptItem{key: f.RequestID}); ok && old.value.WrittenMS > f.WrittenMS-receiptTTL.Milliseconds() {
		return ErrCorrupt
	}
	for _, m := range f.Mutations {
		if m.Delete {
			e.state.Delete(item{key: m.Key})
		} else {
			e.state.ReplaceOrInsert(item{m.Key, bytes.Clone(m.Value)})
		}
	}
	e.version = f.Revision
	e.receipts.ReplaceOrInsert(receiptItem{f.RequestID, Receipt{WrittenMS: f.WrittenMS, Revision: f.Revision, Digest: f.Digest, Matched: f.Matched, Failed: f.Failed}})
	return nil
}

// Recover seals the entire reachable chain before allowing any new writes. A
// successor is reachable only through a complete NEXT record in its parent;
// therefore an old writer cannot publish a fresh writable segment behind us.
func (n *Node) recover(ctx context.Context, e *engine, previous uint64) error {
	seen := e.live
	var replay func(uint64, uint64) error
	replay = func(id, offset uint64) error {
		if id == 0 {
			return nil
		}
		if seen[id] {
			return fmt.Errorf("%w: journal cycle", ErrCorrupt)
		}
		seen[id] = true
		r, err := n.storage.Seal(ctx, id)
		if err != nil {
			return err
		}
		defer r.Close()
		reader := &countedReader{Reader: r}
		h, err := decodeFrame(reader)
		if err != nil || h.Kind != 1 {
			return fmt.Errorf("%w: missing header", ErrCorrupt)
		}
		if offset == 0 && h.Snapshot != 0 {
			if seen[h.Snapshot] {
				return ErrCorrupt
			}
			seen[h.Snapshot] = true
			if err = n.restore(ctx, e, h.Snapshot); err != nil {
				return err
			}
		}
		if offset == 0 {
			for _, id := range h.Garbage {
				e.retired[id] = true
			}
		}
		if offset == 0 {
			if err = replay(h.Previous, h.PreviousOffset); err != nil {
				return err
			}
		} else if err = reader.skipTo(offset); err != nil {
			return err
		}
		for {
			before := reader.count
			f, err := decodeFrame(reader)
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			if err != nil {
				return err
			}
			switch f.Kind {
			case 2:
				e.sinceSnapshot += reader.count - before
				if err = e.apply(f); err != nil {
					return err
				}
			case 3:
				if f.Next == 0 {
					return ErrCorrupt
				}
				// Nothing, including an incomplete frame, may follow NEXT.
				var b [1]byte
				if count, tail := r.Read(b[:]); count != 0 || tail != io.EOF {
					return ErrCorrupt
				}
				return replay(f.Next, 0)
			default:
				return ErrCorrupt
			}
		}
	}
	if err := replay(previous, 0); err != nil {
		return err
	}
	for id := range e.retired {
		if id == 0 || e.live[id] {
			return fmt.Errorf("%w: invalid retirement list", ErrCorrupt)
		}
	}
	return nil
}

type countedReader struct {
	io.Reader
	count uint64
}

func (r *countedReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.count += uint64(n)
	return n, err
}

func (r *countedReader) skipTo(offset uint64) error {
	if offset < r.count || offset > 1<<63-1 {
		return ErrCorrupt
	}
	if seek, ok := r.Reader.(interface{ SkipTo(uint64) error }); ok {
		if err := seek.SkipTo(offset); err != nil {
			return err
		}
		r.count = offset
		return nil
	}
	if _, err := io.CopyN(io.Discard, r, int64(offset-r.count)); err != nil {
		return fmt.Errorf("%w: checkpoint offset: %w", ErrCorrupt, err)
	}
	return nil
}

func (n *Node) append(ctx context.Context, e *engine, f frame) error {
	b, err := encode(f)
	if err != nil {
		return err
	}
	t0 := time.Now()
	if err = e.writer.Append(ctx, b); err != nil {
		e.appendErrors.Add(1)
		e.poisoned.Store(true)
		return err
	}
	e.appends.Add(1)
	e.appendBytes.Add(uint64(len(b)))
	e.appendDurationNS.Add(uint64(time.Since(t0).Nanoseconds()))
	e.bytes += uint64(len(b))
	e.sinceSnapshot += uint64(len(b))
	return nil
}
func (n *Node) rotate(ctx context.Context, e *engine) error {
	w, b, err := n.initialized(ctx, e.term, e.domain, e.root.Epoch+"/segment", frame{Kind: 1})
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = w.Release(context.Background())
		}
	}()
	if err = n.append(ctx, e, frame{Kind: 3, Next: w.ID()}); err != nil {
		return err
	}
	w.finish(false)
	if err = e.writer.Close(ctx); err != nil {
		e.poisoned.Store(true)
		return err
	}
	_ = e.writer.Release(context.Background())
	e.writer = w
	e.live[w.ID()] = true
	e.bytes = uint64(len(b))
	e.rotations.Add(1)
	ok = true
	return nil
}

func (n *Node) perform(ctx context.Context, e *engine, q Request) (result Response, resultErr error) {
	// Readers share the immutable view for this revision, including the
	// checks bracketing the copy. Apply, snapshot cloning, rotation and
	// retirement still take the exclusive lock.
	reading := q.Op == "read" || q.Op == "get" || q.Op == "window"
	if reading {
		e.mu.RLock()
		defer e.mu.RUnlock()
	} else {
		e.mu.Lock()
		defer e.mu.Unlock()
	}
	if e.poisoned.Load() {
		return Response{}, errStale
	}
	if n.authority != nil {
		// The lease can expire while queued, during Blob IO, or during a scan.
		// Never return an old result. A complete unacknowledged append may be
		// replayed by the new leader, using its original request ID.
		if err := n.checkTerm(ctx, e.term); err != nil {
			return Response{}, err
		}
		defer func() {
			if err := n.checkTerm(ctx, e.term); err != nil {
				result, resultErr = Response{}, err
			}
		}()
	}
	out := Response{Revision: e.version}
	if reading {
		if q.Expected && q.Revision != e.version {
			return out, ErrConflict
		}
		if q.Op == "get" || q.Op == "window" {
			if len(q.Keys) > 4096 {
				return out, errors.New("too many Blob state keys")
			}
			for _, key := range q.Keys {
				if v, ok := e.state.Get(item{key: key}); ok {
					out.Rows = append(out.Rows, Row{key, bytes.Clone(v.value)})
				}
			}
			if q.Op == "get" {
				return out, nil
			}
			if q.TailEnd <= q.TailStart || q.Reverse {
				return out, errors.New("invalid Blob state window")
			}
			out.Points, out.Rows = out.Rows, nil
			e.state.DescendLessOrEqual(item{key: q.TailEnd}, func(v item) bool {
				if v.key == q.TailEnd {
					return true
				}
				if v.key >= q.TailStart {
					out.TailKey = v.key
				}
				return false
			})
			if q.Limit == 0 {
				return out, nil
			}
		}
		if q.Limit < 1 || q.Limit > 4096 || q.End == "" || q.End <= q.Start {
			return out, errors.New("invalid Blob state scan")
		}
		size := 0
		visit := func(v item) bool {
			if v.key < q.Start {
				return !q.Reverse
			}
			if v.key >= q.End {
				return q.Reverse
			}
			if q.After != "" && ((!q.Reverse && v.key <= q.After) || (q.Reverse && v.key >= q.After)) {
				return true
			}
			if len(out.Rows) == q.Limit || size >= 8<<20 {
				out.More = true
				return false
			}
			out.Rows = append(out.Rows, Row{v.key, bytes.Clone(v.value)})
			size += len(v.value)
			return true
		}
		if q.Reverse {
			start := q.End
			if q.After != "" && q.After < start {
				start = q.After
			}
			e.state.DescendLessOrEqual(item{key: start}, visit)
		} else {
			e.state.AscendGreaterOrEqual(item{key: max(q.Start, q.After)}, visit)
		}
		return out, nil
	}
	if q.Op != "commit" || q.ID == "" {
		return out, errors.New("invalid Blob state operation")
	}
	digest := signature(q)
	var err error
	if found, ok := e.receipts.Get(receiptItem{key: q.ID}); ok && found.value.WrittenMS > time.Now().UnixMilli()-receiptTTL.Milliseconds() {
		old := found.value
		if old.Digest != digest {
			return out, errors.New("request ID reused with different Blob state batch")
		}
		return Response{Revision: old.Revision, Matched: old.Matched, Failed: old.Failed}, nil
	}
	if q.Expected && q.Revision != e.version {
		return out, ErrConflict
	}
	if len(q.Mutations) == 0 {
		out.Matched = true
		return out, nil
	}
	f := frame{WrittenMS: time.Now().UnixMilli(), Kind: 2, Revision: e.version + 1, RequestID: q.ID, Digest: digest, Matched: true, Mutations: q.Mutations}
	for i, c := range q.Compares {
		v, exists := e.state.Get(item{key: c.Key})
		if (c.HasExists && exists != c.Exists) || (c.CompareValue && (!exists || !bytes.Equal(v.value, c.Value))) {
			f.Matched = false
			f.Failed = uint32(i)
			f.Mutations = nil
			break
		}
	}
	if e.bytes >= n.segmentBytes {
		if err = n.rotate(ctx, e); err != nil {
			return out, err
		}
	}
	if err = n.append(ctx, e, f); err != nil {
		return out, err
	}
	if err = e.apply(f); err != nil {
		e.poisoned.Store(true)
		return out, err
	}
	n.maybeCheckpoint(e)
	return Response{Revision: e.version, Matched: f.Matched, Failed: f.Failed}, nil
}

func parseRoot(raw []byte) (Root, error) {
	var r Root
	if len(raw) == 0 {
		return r, nil
	}
	if json.Unmarshal(raw, &r) != nil || r.Format != 1 || r.Blob == 0 || r.Epoch == "" || r.Owner == "" || r.Address == "" {
		return r, ErrCorrupt
	}
	return r, nil
}

// An unpublished header has no user ACKs or incoming links. It is safe to
// abandon it and allocate a different PG when a replica is unavailable. Once
// linked, failures MUST go through closing/recovery, never this retry path.
func (n *Node) initialized(ctx context.Context, term Term, domain, name string, h frame) (*candidate, []byte, error) {
	raw, err := encode(h)
	if err != nil {
		return nil, nil, err
	}
	for attempt := 0; attempt < 8; attempt++ {
		if err = ctx.Err(); err != nil {
			return nil, nil, err
		}
		w, e := n.candidate(ctx, term, domain, name)
		if e != nil {
			return nil, nil, e
		}
		err = w.Append(ctx, raw)
		if err == nil {
			return w, raw, nil
		}
		w.finish(true)
		_ = w.Release(context.Background())
		if !errors.Is(err, ErrUnavailable) {
			return nil, nil, err
		}
	}
	return nil, nil, err
}
