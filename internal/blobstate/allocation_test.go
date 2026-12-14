package blobstate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"
)

type stagedStorage struct {
	*memoryStorage
	allocations         map[string]uint64
	dropReply, applyCAS bool
	seals               int
}

func (s *stagedStorage) Stage(_ context.Context, domain, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.allocations[name] = 0
	return nil
}
func (s *stagedStorage) Forget(_ context.Context, domain, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.allocations, name)
	return nil
}
func (s *stagedStorage) Pending(context.Context, string) (map[string]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := map[string]uint64{}
	for k, id := range s.allocations {
		if id != 0 {
			v[k] = id
		}
	}
	return v, nil
}
func (s *stagedStorage) Create(ctx context.Context, name string) (Writer, error) {
	w, err := s.memoryStorage.Create(ctx, name)
	if err == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, ok := s.allocations[name]; !ok {
			return nil, errors.New("allocation intent missing before create")
		}
		s.allocations[name] = w.ID()
	}
	return w, err
}
func (s *stagedStorage) Seal(ctx context.Context, id uint64) (io.ReadCloser, error) {
	s.mu.Lock()
	s.seals++
	s.mu.Unlock()
	return s.memoryStorage.Seal(ctx, id)
}
func (s *stagedStorage) CAS(ctx context.Context, domain string, old, next []byte, id string) (bool, error) {
	if s.dropReply {
		s.dropReply = false
		if s.applyCAS {
			_, _ = s.memoryStorage.CAS(ctx, domain, old, next, id)
		}
		return false, context.DeadlineExceeded
	}
	return s.memoryStorage.CAS(ctx, domain, old, next, id)
}
func TestLostCheckpointReplyReconcilesCandidates(t *testing.T) {
	for _, applied := range []bool{true, false} {
		t.Run(fmt.Sprint(applied), func(t *testing.T) {
			s := &stagedStorage{memoryStorage: newMemory(), allocations: map[string]uint64{}}
			n, err := Open(s, Options{SegmentBytes: 1800})
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close()
			for i := 0; i < 12; i++ {
				put(t, n, fmt.Sprint(i), "k", fmt.Sprint(i))
			}
			s.applyCAS, s.dropReply = applied, true
			if err = n.Checkpoint(context.Background(), "test"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			if s.seals != 0 {
				t.Fatal("checkpoint re-read historical log segments")
			}
			ids, _ := s.Pending(context.Background(), "test")
			if len(ids) != 2 {
				t.Fatal("ambiguous snapshot and root must remain staged", ids)
			}
			if err = n.Close(); err != nil {
				t.Fatal(err)
			}
			m, err := Open(s, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			got := rows(t, m)
			if got.Revision != 12 || len(got.Rows) != 1 || string(got.Rows[0].Value) != "11" {
				t.Fatal(got)
			}
			until := time.Now().Add(time.Second)
			for {
				left, _ := s.Pending(context.Background(), "test")
				if len(left) == 0 {
					break
				}
				if time.Now().After(until) {
					t.Fatal("stale markers", left)
				}
				time.Sleep(time.Millisecond)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			for _, id := range ids {
				if (s.blobs[id] != nil) != applied {
					t.Fatal("candidate liveness mismatch", id, applied)
				}
			}
		})
	}
}

func TestCheckpointKeepsRotationsDuringUpload(t *testing.T) {
	s := newMemory()
	n := openNode(t, s, Options{SegmentBytes: 1800})
	for i := 0; i < 12; i++ {
		put(t, n, fmt.Sprint(i), "a", fmt.Sprint(i))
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
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot not started")
	}
	for i := 12; i < 32; i++ {
		put(t, n, fmt.Sprint(i), "a", fmt.Sprint(i))
	}
	close(pause)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	e := n.slots["test"].engine
	e.mu.Lock()
	debt := e.sinceSnapshot
	e.mu.Unlock()
	if debt == 0 {
		t.Fatal("post-cut writes lost from checkpoint budget")
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	m := openNode(t, s, Options{})
	got := rows(t, m)
	if got.Revision != 32 || string(got.Rows[0].Value) != "31" {
		t.Fatal(got)
	}
	if err := m.Checkpoint(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if got := rows(t, openNode(t, s, Options{})); got.Revision != 32 {
		t.Fatal(got)
	}
}

func TestRecoveryRejectsLiveGarbageBeforeDelete(t *testing.T) {
	s := newMemory()
	n := openNode(t, s, Options{})
	put(t, n, "1", "k", "v")
	if err := n.Checkpoint(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	root, err := parseRoot(s.roots["test"])
	if err != nil {
		t.Fatal(err)
	}
	h, err := decodeFrame(bytes.NewReader(s.blobs[root.Blob].data))
	if err != nil || h.Snapshot == 0 {
		t.Fatal(h, err)
	}
	h.Garbage = append(h.Garbage, h.Snapshot)
	raw, err := encode(h)
	if err != nil {
		t.Fatal(err)
	}
	s.blobs[root.Blob].data = raw
	m := openNode(t, s, Options{})
	if _, err = m.Execute(context.Background(), Request{Domain: "test", Op: "get"}); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if s.blobs[h.Snapshot] == nil {
		t.Fatal("referenced snapshot deleted on failed recovery")
	}
}
