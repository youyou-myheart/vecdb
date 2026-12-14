package blobstate

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Term is the advertised journal writer for one pool. A remote address is
// only a routing hint. Local authority requires the current readable term.
type Term struct {
	Owner, Address    string
	ConfigEpoch, Slot uint64
}

// Authority replaces root election by KV CAS. Current may return an empty
// Term during takeover. Root and Publish must reject a stale local term.
type Authority interface {
	Start(id, address string) error
	Current(context.Context) (Term, error)
	Root(context.Context, Term, string) ([]byte, error)
	Publish(context.Context, Term, string, []byte, []byte) (bool, error)
	Close() error
}

func (n *Node) root(ctx context.Context, term Term, domain string) ([]byte, error) {
	if n.authority != nil {
		return n.authority.Root(ctx, term, domain)
	}
	return n.storage.Root(ctx, domain)
}

func (n *Node) publish(ctx context.Context, term Term, domain string, old, next []byte) (bool, error) {
	if n.authority != nil {
		return n.authority.Publish(ctx, term, domain, old, next)
	}
	return n.storage.CAS(ctx, domain, old, next, uuid.NewString())
}

func (n *Node) checkTerm(ctx context.Context, term Term) error {
	current, err := n.authority.Current(ctx)
	if err != nil {
		return err
	}
	if current != term || current.Owner != n.id {
		return errStale
	}
	return nil
}

// No peer RPC failure can authorize an election. Wait for a replicated
// advertisement, never relay a forwarded request to another peer.
func (n *Node) managed(ctx context.Context, q Request, forwarded bool) (Response, error) {
	if len(q.Domain) == 0 || len(q.Domain) > 4096 || !utf8.ValidString(q.Domain) {
		return Response{}, errors.New("invalid Blob state domain")
	}
	start := time.Now()
	for {
		term, err := n.authority.Current(ctx)
		if err != nil {
			return Response{}, err
		}
		if term.Owner == n.id {
			if forwarded && q.ForwardTo != term {
				return Response{}, errStale
			}
			return n.local(ctx, q, term, forwarded)
		}
		if forwarded {
			return Response{}, errStale
		}
		if term.Owner != "" {
			q.ForwardTo = term
			out, err := n.remote(ctx, term.Address, q)
			if !errors.Is(err, errStale) && !errors.Is(err, errRecovering) && !unreachable(err) {
				return out, err
			}
			if errors.Is(err, ErrUnavailable) {
				return out, err
			}
		}
		if time.Since(start) >= 3*n.peerTimeout {
			return Response{}, ErrUnavailable
		}
		select {
		case <-ctx.Done():
			return Response{}, ctx.Err()
		case <-n.ctx.Done():
			return Response{}, ErrClosed
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// Only recovery is shared. Each caller performs its own operation under the
// engine lock and checks its own term and deadline. Never hold slot.mu over IO.
type recovery struct {
	term Term
	done chan struct{}
	err  error
}

func (n *Node) local(ctx context.Context, q Request, term Term, forwarded bool) (Response, error) {
	s, err := n.getSlot(q.Domain)
	if err != nil {
		return Response{}, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return Response{}, err
		}
		s.mu.RLock()
		e, r := s.engine, s.recovering
		s.mu.RUnlock()
		if r == nil && e != nil && e.term == term && !e.poisoned.Load() {
			return n.perform(ctx, e, q)
		}
		if r == nil {
			s.mu.Lock()
			if s.recovering != nil || e != s.engine {
				s.mu.Unlock()
				continue
			}
			if err := n.enter(); err != nil {
				s.mu.Unlock()
				return Response{}, err
			}
			r = &recovery{term: term, done: make(chan struct{})}
			s.recovering = r
			s.mu.Unlock()
			go n.recoverSlot(q.Domain, s, e, r)
		} else if forwarded {
			// A peer can retry without blocking a forwarding chain.
			return Response{}, errRecovering
		}
		select {
		case <-ctx.Done():
			return Response{}, ctx.Err()
		case <-n.ctx.Done():
			return Response{}, ErrClosed
		case <-r.done:
			if r.term == term && r.err != nil {
				return Response{}, r.err
			}
		}
	}
}

func (n *Node) recoverSlot(domain string, s *slot, old *engine, r *recovery) {
	defer n.wg.Done()
	// Recovery belongs to the node. Losing the first caller must not cancel
	// publication midway or force all other readers to allocate a new root.
	ctx := n.ctx
	next := &slot{engine: old}
	err := n.checkTerm(ctx, r.term)
	if err == nil {
		var raw []byte
		raw, err = n.root(ctx, r.term, domain)
		if err == nil {
			var previous Root
			previous, err = parseRoot(raw)
			if err == nil {
				err = n.acquire(ctx, domain, next, raw, previous, r.term)
			}
		}
	}
	s.mu.Lock()
	if err == nil {
		s.engine = next.engine
	}
	r.err = err
	s.recovering = nil
	close(r.done)
	s.mu.Unlock()
}
