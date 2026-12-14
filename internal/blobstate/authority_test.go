package blobstate

import (
	"bytes"
	"context"
	"errors"
	"testing"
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
