package blobstate

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

// Storage model for pausing at the exact boundary between a complete Blob
// append and returning the receipt. The onebox covers actual FHA elections.
type testDirectory struct {
	term Term
	root []byte
}

func (d *testDirectory) Start(id, addr string) error {
	d.term = Term{Owner: id, Address: addr}
	return nil
}
func (d *testDirectory) Current(context.Context) (Term, error) { return d.term, nil }
func (d *testDirectory) Root(_ context.Context, term Term, _ string) ([]byte, error) {
	if term != d.term {
		return nil, errStale
	}
	return bytes.Clone(d.root), nil
}
func (d *testDirectory) Publish(_ context.Context, term Term, _ string, previous, next []byte) (bool, error) {
	if term != d.term {
		return false, errStale
	}
	if !bytes.Equal(previous, d.root) {
		return false, nil
	}
	d.root = bytes.Clone(next)
	return true, nil
}
func (d *testDirectory) Close() error { return nil }

type changeTermWriter struct {
	Writer
	d *testDirectory
}

func (w changeTermWriter) Append(ctx context.Context, data []byte) error {
	err := w.Writer.Append(ctx, data)
	w.d.term.Slot++
	return err
}

func TestTermChangedDuringAppend(t *testing.T) {
	store := newMemory()
	d := new(testDirectory)
	n := openNode(t, store, Options{Authority: d})
	ctx := context.Background()
	put(t, n, "first", "a", "v")
	s, err := n.getSlot("test")
	if err != nil {
		t.Fatal(err)
	}
	old, term := s.engine, d.term
	old.writer = changeTermWriter{old.writer, d}
	q := Request{Domain: "test", Op: "commit", ID: "ambiguous", Mutations: []Mutation{{Key: "b", Value: []byte("tail")}}}
	if result, err := n.Execute(ctx, q); !errors.Is(err, errStale) || result.Matched || result.Revision != 0 {
		t.Fatal("lost term returned a receipt", result, err)
	}
	q.ForwardTo = term
	if _, err = n.managed(ctx, q, true); !errors.Is(err, errStale) {
		t.Fatal("accepted stale forward", err)
	}
	if _, err = n.perform(ctx, old, Request{Op: "get", Keys: []string{"a"}}); !errors.Is(err, errStale) {
		t.Fatal("old lease allowed a read", err)
	}
	// A new term in the same process must close the old chain and recover
	// the complete frame exactly once, even when retrying the same request.
	q.ForwardTo = Term{}
	if result, err := n.Execute(ctx, q); err != nil || result.Revision != 2 || !result.Matched {
		t.Fatal(result, err)
	}
	if r := rows(t, n); r.Revision != 2 || len(r.Rows) != 2 || string(r.Rows[1].Value) != "tail" {
		t.Fatal(r)
	}
	if !store.blobs[old.root.Blob].sealed || s.engine == old || store.cas != 0 || len(store.roots) != 0 {
		t.Fatal("takeover reused an open chain or consulted KV for ownership")
	}
}

// Stop two readers inside the engine lock. The third Current call is
// the check after copying data, where the test can simulate a lost term.
type readProbeKey struct{}
type readProbe struct {
	calls  int
	change bool
}
type readDirectory struct {
	testDirectory
	entered chan struct{}
	release chan struct{}
}

func (d *readDirectory) Current(ctx context.Context) (Term, error) {
	term := d.term
	if p, ok := ctx.Value(readProbeKey{}).(*readProbe); ok {
		p.calls++
		switch p.calls {
		case 2:
			d.entered <- struct{}{}
			<-d.release
		case 3:
			if p.change {
				term.ConfigEpoch++
			}
		}
	}
	return term, nil
}

func TestConcurrentReadersCheckTermBeforeAndAfter(t *testing.T) {
	d := &readDirectory{entered: make(chan struct{}, 2), release: make(chan struct{})}
	n := openNode(t, newMemory(), Options{Authority: d})
	put(t, n, "create", "a", "abc")
	s, err := n.getSlot("test")
	if err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		r     Response
		err   error
		probe readProbe
	}
	results := make(chan outcome, 2)
	for i := 0; i < 2; i++ {
		go func(change bool) {
			probe := readProbe{change: change}
			ctx := context.WithValue(context.Background(), readProbeKey{}, &probe)
			r, err := n.Execute(ctx, Request{Domain: "test", Op: "get", Keys: []string{"a"}})
			results <- outcome{r, err, probe}
		}(i == 1)
	}
	func() {
		defer close(d.release)
		for i := 0; i < 2; i++ {
			select {
			case <-d.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("same-domain readers serialized")
			}
		}
		if s.engine.mu.TryLock() {
			s.engine.mu.Unlock()
			t.Fatal("writer admitted during reads")
		}
		if !s.mu.TryLock() {
			t.Fatal("reader retained slot through engine lookup")
		}
		s.mu.Unlock()
	}()
	for i := 0; i < 2; i++ {
		got := <-results
		if got.probe.calls != 3 {
			t.Fatal("missing lease check", got)
		}
		if got.probe.change {
			if !errors.Is(got.err, errStale) || got.r.Revision != 0 || len(got.r.Rows) != 0 {
				t.Fatal("stale read returned data", got)
			}
		} else if got.err != nil || got.r.Revision != 1 || len(got.r.Rows) != 1 || string(got.r.Rows[0].Value) != "abc" {
			t.Fatal(got)
		}
	}
}

type pausedDirectory struct {
	testDirectory
	entered, resume chan struct{}
}

func (d *pausedDirectory) Root(ctx context.Context, term Term, domain string) ([]byte, error) {
	select {
	case d.entered <- struct{}{}:
	default:
	}
	select {
	case <-d.resume:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return d.testDirectory.Root(ctx, term, domain)
}

func TestOneRecoveryPerDomainWithIndependentWaiters(t *testing.T) {
	d := &pausedDirectory{entered: make(chan struct{}, 1), resume: make(chan struct{})}
	store := newMemory()
	n := openNode(t, store, Options{Authority: d})
	q := Request{Domain: "d", Op: "get", Keys: []string{"k"}}
	invoke := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := n.Execute(ctx, q); done <- err }()
		return done
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := invoke(ctx)
	select {
	case <-d.entered:
	case <-time.After(time.Second):
		t.Fatal("recovery did not start")
	}
	var waiting []<-chan error
	for i := 0; i < 12; i++ {
		waiting = append(waiting, invoke(context.Background()))
	}
	cancel()
	select {
	case err := <-first:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("first waiter blocked on recovery IO")
	}
	short, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	if err := <-invoke(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	close(d.resume)
	for _, w := range waiting {
		if err := <-w; err != nil {
			t.Fatal(err)
		}
	}
	if store.next != 1 || store.cas != 0 {
		t.Fatalf("created %d roots, KV CAS %d", store.next, store.cas)
	}
}
