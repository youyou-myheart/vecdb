package blobstate

import (
	"context"
	"log"
	"maps"
	"time"

	"github.com/google/uuid"
)

// Record a random, single-use name before Create. This index is independent
// of the root CAS and never participates in a mutation batch.
type AllocationIndex interface {
	Stage(ctx context.Context, domain, name string) error
	Pending(ctx context.Context, domain string) ([]string, error)
	// Zero means a Create may still be in flight. Keep its marker.
	LookupAllocation(ctx context.Context, name string) (uint64, error)
	Forget(ctx context.Context, domain, name string) error
}

// An authority can keep allocation intents in its own replicated directory.
// The returned handle remains bound to this term, including deferred cleanup.
type AllocationAuthority interface {
	Allocations(Term) AllocationIndex
}

func (n *Node) allocations(term Term) AllocationIndex {
	if a, ok := n.authority.(AllocationAuthority); ok {
		return a.Allocations(term)
	}
	idx, _ := n.storage.(AllocationIndex)
	return idx
}

type candidate struct {
	index AllocationIndex
	Writer
	node         *Node
	domain, name string
}

func (n *Node) candidate(ctx context.Context, term Term, domain, kind string) (*candidate, error) {
	name := kind + "/" + uuid.NewString()
	idx := n.allocations(term)
	if idx != nil {
		if err := idx.Stage(ctx, domain, name); err != nil {
			return nil, err
		}
	}
	w, err := n.storage.Create(ctx, name)
	if err != nil {
		return nil, err
	} // the Create reply may have been lost
	return &candidate{idx, w, n, domain, name}, nil
}

// discard is safe only before publication was attempted or after a
// definitive CAS miss. A lost CAS/NEXT reply must leave the marker intact.
func (c *candidate) finish(discard bool) {
	c.node.resolve(c.index, c.domain, c.name, c.ID(), discard)
}

func (n *Node) resolve(idx AllocationIndex, domain, name string, id uint64, discard bool) {
	ctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
	defer cancel()
	if discard {
		if err := n.storage.Delete(ctx, id); err != nil {
			log.Printf("Blob state candidate %d cleanup deferred: %v", id, err)
			return
		}
	}
	if idx != nil {
		if err := idx.Forget(ctx, domain, name); err != nil {
			log.Printf("Blob state allocation %d still indexed: %v", id, err)
		}
	}
}

// Capture before the election, never after it. By the time replay finishes
// every path that could have referenced one of these candidates is sealed.
// A subsequent writer can only introduce fresh names, outside this set.
func (n *Node) pending(ctx context.Context, term Term, domain string) []string {
	idx := n.allocations(term)
	if idx == nil {
		return nil
	}
	names, err := idx.Pending(ctx, domain)
	if err != nil {
		log.Printf("Blob state allocation scan deferred for %q: %v", domain, err)
		return nil
	}
	return names
}

func (n *Node) sweep(e *engine, pending []string) {
	if len(pending) == 0 || n.enter() != nil {
		return
	}
	// Only these names predate publication. Pin reachability at the replay
	// cut, then resolve names off the recovery path without holding engine.mu.
	live := maps.Clone(e.live)
	idx := n.allocations(e.term)
	go func() {
		defer n.wg.Done()
		for _, name := range pending {
			if n.ctx.Err() != nil {
				return
			}
			id, err := idx.LookupAllocation(n.ctx, name)
			if err != nil {
				log.Printf("Blob state allocation lookup deferred for %q: %v", e.domain, err)
				continue
			}
			if id == 0 {
				continue
			}
			if n.authority != nil && n.checkTerm(n.ctx, e.term) != nil {
				return
			}
			n.resolve(idx, e.domain, name, id, !live[id])
		}
	}()
}
