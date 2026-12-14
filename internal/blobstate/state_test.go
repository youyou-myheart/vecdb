package blobstate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"
)

// A storage-model fault injector, not evidence of real filesystem short writes.
type memoryBlob struct {
	data   []byte
	sealed bool
}
type memoryStorage struct {
	mu              sync.Mutex
	roots           map[string][]byte
	blobs           map[uint64]*memoryBlob
	next            uint64
	cas, appends    int
	failAfter       int // -1 disabled, otherwise persist this many bytes then fail
	failError       error
	pauseSnapshot   chan struct{}
	snapshotEntered chan struct{}
}

func newMemory() *memoryStorage {
	return &memoryStorage{roots: make(map[string][]byte), blobs: make(map[uint64]*memoryBlob), failAfter: -1}
}
func (s *memoryStorage) Root(ctx context.Context, domain string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.roots[domain]), ctx.Err()
}
func (s *memoryStorage) CAS(ctx context.Context, domain string, old, next []byte, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !bytes.Equal(s.roots[domain], old) {
		return false, nil
	}
	s.roots[domain] = bytes.Clone(next)
	s.cas++
	return true, nil
}
func (s *memoryStorage) Create(ctx context.Context, name string) (Writer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	s.blobs[s.next] = &memoryBlob{}
	return &memoryWriter{s: s, id: s.next, snapshot: len(name) >= 10 && name[:10] == "checkpoint"}, nil
}
func (s *memoryStorage) Seal(ctx context.Context, id uint64) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.blobs[id]
	if b == nil {
		return nil, fmt.Errorf("missing blob %d", id)
	}
	b.sealed = true
	return io.NopCloser(bytes.NewReader(bytes.Clone(b.data))), ctx.Err()
}
func (s *memoryStorage) Delete(ctx context.Context, id uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.blobs, id)
	return ctx.Err()
}

type memoryWriter struct {
	s        *memoryStorage
	id       uint64
	snapshot bool
}

func (w *memoryWriter) ID() uint64 { return w.id }
func (w *memoryWriter) Append(ctx context.Context, p []byte) error {
	w.s.mu.Lock()
	if w.snapshot && w.s.pauseSnapshot != nil {
		pause, entered := w.s.pauseSnapshot, w.s.snapshotEntered
		w.s.pauseSnapshot = nil
		close(entered)
		w.s.mu.Unlock()
		select {
		case <-pause:
		case <-ctx.Done():
			return ctx.Err()
		}
		w.s.mu.Lock()
	}
	defer w.s.mu.Unlock()
	b := w.s.blobs[w.id]
	if b == nil || b.sealed {
		return errors.New("writer fenced")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w.s.appends++
	if w.s.failAfter >= 0 {
		n := min(len(p), w.s.failAfter)
		b.data = append(b.data, p[:n]...)
		w.s.failAfter = -1
		if w.s.failError != nil {
			return w.s.failError
		}
		return errors.New("injected ambiguous append")
	}
	b.data = append(b.data, p...)
	return nil
}
func (w *memoryWriter) Close(ctx context.Context) error {
	r, err := w.s.Seal(ctx, w.id)
	if r != nil {
		r.Close()
	}
	return err
}
func (w *memoryWriter) Release(context.Context) error { return nil }
func openNode(t *testing.T, s *memoryStorage, o Options) *Node {
	t.Helper()
	n, err := Open(s, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := n.Close(); err != nil {
			t.Error(err)
		}
	})
	return n
}
func put(t *testing.T, n *Node, id, key, value string) Response {
	t.Helper()
	r, err := n.Execute(context.Background(), Request{Domain: "test", Op: "commit", ID: id, Mutations: []Mutation{{Key: key, Value: []byte(value)}}})
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func rows(t *testing.T, n *Node) Response {
	t.Helper()
	r, err := n.Execute(context.Background(), Request{Domain: "test", Op: "read", Start: "", End: "z", Limit: 4096})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestJournalOnlyElectionUsesKV(t *testing.T) {
	s := newMemory()
	n := openNode(t, s, Options{SegmentBytes: 4096})
	for i := 0; i < 30; i++ {
		put(t, n, fmt.Sprint(i), fmt.Sprintf("k%02d", i), "v")
	}
	if r := rows(t, n); len(r.Rows) != 30 || r.Revision != 30 {
		t.Fatal(r)
	}
	s.mu.Lock()
	cas, blobs := s.cas, s.next
	s.mu.Unlock()
	if cas != 1 || blobs < 2 {
		t.Fatalf("KV CAS=%d blobs=%d; expected one election and segment rotation", cas, blobs)
	}
	q := Request{Domain: "test", Op: "read", Start: "k00", End: "k29", Reverse: true, Limit: 3}
	r, err := n.Execute(context.Background(), q)
	if err != nil || len(r.Rows) != 3 || r.Rows[0].Key != "k28" || !r.More {
		t.Fatal(r, err)
	}
}
func TestRevisionCompareAndDedup(t *testing.T) {
	s := newMemory()
	n := openNode(t, s, Options{})
	put(t, n, "first", "a", "one")
	q := Request{Domain: "test", Op: "commit", ID: "cas", Expected: true, Revision: 1, Mutations: []Mutation{{Key: "a", Value: []byte("two")}, {Key: "b", Value: []byte("two")}}}
	r, err := n.Execute(context.Background(), q)
	if err != nil || r.Revision != 2 {
		t.Fatal(r, err)
	}
	r, err = n.Execute(context.Background(), q)
	if err != nil || r.Revision != 2 {
		t.Fatal(r, err)
	}
	q.ID = "stale"
	if _, err = n.Execute(context.Background(), q); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	q.ID = "cas"
	q.Mutations[0].Value = []byte("different")
	if _, err = n.Execute(context.Background(), q); err == nil {
		t.Fatal("reused ID accepted")
	}
	q = Request{Domain: "test", Op: "commit", ID: "condition", Compares: []Compare{{Key: "a", CompareValue: true, Value: []byte("bad")}}, Mutations: []Mutation{{Key: "a", Delete: true}}}
	r, err = n.Execute(context.Background(), q)
	if err != nil || r.Matched {
		t.Fatal(r, err)
	}
	if got := rows(t, n); len(got.Rows) != 2 || string(got.Rows[0].Value) != "two" {
		t.Fatal(got)
	}
}
func TestRemoteWriterAndTakeoverFencesOld(t *testing.T) {
	s := newMemory()
	a := openNode(t, s, Options{SegmentBytes: 4096})
	b := openNode(t, s, Options{})
	put(t, a, "a", "a", "one")
	put(t, b, "b", "b", "two")
	s.mu.Lock()
	cas := s.cas
	s.mu.Unlock()
	if cas != 1 {
		t.Fatal("live peer was replaced", cas)
	}
	for i := 0; i < 12; i++ {
		put(t, a, fmt.Sprint(i), fmt.Sprintf("k%d", i), "v")
	}
	a.mu.Lock()
	old := a.slots["test"].engine
	a.mu.Unlock()
	old.mu.Lock()
	writer := old.writer
	old.mu.Unlock()
	// Model a partitioned process: its storage writer remains alive, but its
	// peer RPC endpoint is unreachable. The new process must physically fence it.
	a.server.Stop()
	put(t, b, "new", "c", "three")
	data, _ := encode(frame{Kind: 2, Revision: 999, RequestID: "stale", Mutations: []Mutation{{Key: "bad", Value: []byte("x")}}})
	if err := writer.Append(context.Background(), data); err == nil {
		t.Fatal("stale writer still appended")
	}
	if got := rows(t, b); len(got.Rows) != 15 {
		t.Fatal(got)
	}
}
func TestAmbiguousAppendRecovery(t *testing.T) {
	for _, cut := range []int{7, 1 << 20} {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			s := newMemory()
			n := openNode(t, s, Options{})
			put(t, n, "base", "a", "one")
			s.mu.Lock()
			s.failAfter = cut
			s.mu.Unlock()
			q := Request{Domain: "test", Op: "commit", ID: "uncertain", Mutations: []Mutation{{Key: "b", Value: []byte("two")}}}
			if _, err := n.Execute(context.Background(), q); err == nil {
				t.Fatal("expected injected error")
			}
			r, err := n.Execute(context.Background(), q)
			if err != nil || r.Revision != 2 {
				t.Fatal(r, err)
			}
			if got := rows(t, n); len(got.Rows) != 2 || got.Revision != 2 {
				t.Fatal(got)
			}
		})
	}
}
func TestCheckpointDoesNotBlockAndDeleteSurvives(t *testing.T) {
	s := newMemory()
	n := openNode(t, s, Options{})
	for i := 0; i < 10; i++ {
		put(t, n, fmt.Sprint(i), fmt.Sprintf("k%d", i), "before")
	}
	pause, entered := make(chan struct{}), make(chan struct{})
	s.mu.Lock()
	s.pauseSnapshot = pause
	s.snapshotEntered = entered
	s.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- n.Checkpoint(context.Background(), "test") }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("snapshot did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := n.Execute(ctx, Request{Domain: "test", Op: "commit", ID: "delete", Mutations: []Mutation{{Key: "k0", Delete: true}, {Key: "k1", Value: []byte("after")}}})
	if err != nil {
		close(pause)
		t.Fatal("online request blocked by snapshot", err)
	}
	close(pause)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if err = n.Close(); err != nil {
		t.Fatal(err)
	}
	m := openNode(t, s, Options{})
	got := rows(t, m)
	if len(got.Rows) != 9 || got.Rows[0].Key != "k1" || string(got.Rows[0].Value) != "after" {
		t.Fatal(got)
	}
	put(t, m, "more", "kz", "resumed")
	if err = m.Checkpoint(context.Background(), "test"); err != nil {
		t.Fatal("second checkpoint", err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	p := openNode(t, s, Options{})
	if got := rows(t, p); len(got.Rows) != 10 {
		t.Fatal(got)
	}
}
func TestCompleteCorruptionFailsClosed(t *testing.T) {
	s := newMemory()
	n := openNode(t, s, Options{})
	put(t, n, "a", "a", "one")
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	root, _ := parseRoot(s.roots["test"])
	b := s.blobs[root.Blob]
	b.data[len(b.data)-1] ^= 0x80
	s.mu.Unlock()
	m := openNode(t, s, Options{})
	if _, err := m.Execute(context.Background(), Request{Domain: "test", Op: "read", End: "z", Limit: 1}); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}

func TestUnavailableRecoversBeforeRetry(t *testing.T) {
	for _, cut := range []int{7, 1 << 20} {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			s := newMemory()
			n := openNode(t, s, Options{})
			put(t, n, "first", "a", "one")
			s.mu.Lock()
			s.failAfter = cut
			s.failError = ErrUnavailable
			s.mu.Unlock()
			if got := put(t, n, "second", "b", "two"); got.Revision != 2 {
				t.Fatal(got)
			}
			if got := rows(t, n); got.Revision != 2 || len(got.Rows) != 2 {
				t.Fatal(got)
			}
			s.mu.Lock()
			cas := s.cas
			s.mu.Unlock()
			if cas != 2 {
				t.Fatalf("retry bypassed epoch recovery: elections=%d", cas)
			}
		})
	}
}
func TestUnpublishedHeaderFailure(t *testing.T) {
	s := newMemory()
	s.failAfter = 7
	s.failError = ErrUnavailable
	n := openNode(t, s, Options{})
	put(t, n, "first", "a", "one")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cas != 1 || len(s.blobs) != 1 {
		t.Fatalf("unpublished candidate was linked or leaked: CAS=%d blobs=%d", s.cas, len(s.blobs))
	}
}
func TestRepeatedCheckpointWithRotationAndGC(t *testing.T) {
	s := newMemory()
	n := openNode(t, s, Options{SegmentBytes: 2048})
	for round := 0; round < 4; round++ {
		for i := 0; i < 10; i++ {
			put(t, n, fmt.Sprintf("%d-%d", round, i), fmt.Sprintf("k%02d", i), fmt.Sprint(round))
		}
		if err := n.Checkpoint(context.Background(), "test"); err != nil {
			t.Fatal(round, err)
		}
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	m := openNode(t, s, Options{})
	got := rows(t, m)
	if len(got.Rows) != 10 || got.Revision != 40 {
		t.Fatal(got)
	}
	for _, row := range got.Rows {
		if string(row.Value) != "3" {
			t.Fatal(row)
		}
	}
	// Close is allowed to cancel physical GC. Its durable retry list must be
	// honored after recovery; the new epoch adds one live root to the 3 roots
	// needed by the previous checkpoint (snapshot, cut, checkpoint root).
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		count := len(s.blobs)
		s.mu.Unlock()
		if count <= 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("persisted GC list was not retried after restart: %d blobs", count)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRecoveringPeerIsNotReplaced(t *testing.T) {
	s := newMemory()
	a := openNode(t, s, Options{})
	b := openNode(t, s, Options{PeerTimeout: 10 * time.Millisecond})
	put(t, a, "first", "a", "one")
	a.mu.Lock()
	slot := a.slots["test"]
	a.mu.Unlock()
	// Controlled recovery-gate pause, longer than the peer RPC timeout.
	slot.mu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := b.Execute(context.Background(), Request{Domain: "test", Op: "read", End: "z", Limit: 10})
		done <- err
	}()
	timer := time.NewTimer(75 * time.Millisecond)
	select {
	case err := <-done:
		slot.mu.Unlock()
		timer.Stop()
		t.Fatal("live recovering peer was failed", err)
	case <-timer.C:
	}
	s.mu.Lock()
	cas := s.cas
	s.mu.Unlock()
	slot.mu.Unlock()
	if cas != 1 {
		t.Fatal("recovery triggered another election", cas)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
func TestBusyWriterTimeoutDoesNotElect(t *testing.T) {
	s := newMemory()
	a := openNode(t, s, Options{})
	b := openNode(t, s, Options{PeerTimeout: 20 * time.Millisecond})
	put(t, a, "first", "a", "one")
	a.mu.Lock()
	e := a.slots["test"].engine
	a.mu.Unlock()
	e.mu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := b.Execute(ctx, Request{Domain: "test", Op: "read", End: "z", Limit: 10})
	e.mu.Unlock()
	if err == nil {
		t.Fatal("paused writer unexpectedly replied")
	}
	s.mu.Lock()
	cas := s.cas
	s.mu.Unlock()
	if cas != 1 {
		t.Fatal("queue delay was mistaken for process failure", cas)
	}
}

func TestRemoteAbsentCondition(t *testing.T) {
	s := newMemory()
	a := openNode(t, s, Options{})
	b := openNode(t, s, Options{})
	put(t, a, "first", "a", "immutable")
	q := Request{Domain: "test", Op: "commit", ID: "no-overwrite", Compares: []Compare{{Key: "a", HasExists: true, Exists: false}}, Mutations: []Mutation{{Key: "a", Value: []byte("overwritten")}}}
	v, err := b.Execute(context.Background(), q)
	if err != nil || v.Matched {
		t.Fatal("absent-key condition was lost crossing peer RPC", v, err)
	}
	if got := rows(t, a); string(got.Rows[0].Value) != "immutable" {
		t.Fatal(got)
	}
}

func TestCommandSignatureBoundaries(t *testing.T) {
	q := Request{Op: "commit", ID: "one", Domain: "one", Mutations: []Mutation{{Key: "a", Value: []byte("bc")}}}
	want := signature(q)
	q.ID = "retry"
	q.Domain = "another-independent-domain"
	q.Keys = []string{"unrelated read field"}
	if signature(q) != want {
		t.Fatal("signature depends on routing/peer representation")
	}
	q.Mutations = []Mutation{{Key: "ab", Value: []byte("c")}}
	if signature(q) == want {
		t.Fatal("signature lacks key/value length boundary")
	}
	q.Mutations = []Mutation{{Key: "a", Value: []byte("bc")}}
	q.Compares = []Compare{{Key: "x"}}
	none := signature(q)
	q.Compares[0].HasExists = true
	absent := signature(q)
	q.Compares[0].Exists = true
	present := signature(q)
	if none == absent || absent == present || none == present {
		t.Fatal("existence condition is ambiguous")
	}
}
