package blobstate

import (
	"context"
	"log"
	"time"

	"github.com/google/uuid"
)

// Record a random, single-use name before Create. This index is independent
// of the root CAS and never participates in a mutation batch.
type AllocationIndex interface {
	Stage(ctx context.Context, domain, name string) error
	Pending(ctx context.Context, domain string) (map[string]uint64, error)
	Forget(ctx context.Context, domain, name string) error
}

type candidate struct {
	Writer
	node         *Node
	domain, name string
}

func (n *Node) candidate(ctx context.Context, domain, kind string) (*candidate, error) {
	name := kind + "/" + uuid.NewString()
	if idx, ok := n.storage.(AllocationIndex); ok {
		if err := idx.Stage(ctx, domain, name); err != nil {
			return nil, err
		}
	}
	w, err := n.storage.Create(ctx, name)
	if err != nil {
		return nil, err
	} // the Create reply may have been lost
	return &candidate{w, n, domain, name}, nil
}

// discard is safe only before publication was attempted or after a
// definitive CAS miss. A lost CAS/NEXT reply must leave the marker intact.
func (c *candidate) finish(discard bool) {
	c.node.resolve(c.domain, c.name, c.ID(), discard)
}

func (n *Node) resolve(domain, name string, id uint64, discard bool) {
	ctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
	defer cancel()
	if discard {
		if err := n.storage.Delete(ctx, id); err != nil {
			log.Printf("Blob state candidate %d cleanup deferred: %v", id, err)
			return
		}
	}
	if idx, ok := n.storage.(AllocationIndex); ok {
		if err := idx.Forget(ctx, domain, name); err != nil {
			log.Printf("Blob state allocation %d still indexed: %v", id, err)
		}
	}
}

// Capture before the election, never after it. By the time replay finishes
// every path that could have referenced one of these candidates is sealed.
// A subsequent writer can only introduce fresh names, outside this set.
func (n *Node) pending(ctx context.Context, domain string) map[string]uint64 {
	idx, ok := n.storage.(AllocationIndex)
	if !ok {
		return nil
	}
	ids, err := idx.Pending(ctx, domain)
	if err != nil {
		log.Printf("Blob state allocation scan deferred for %q: %v", domain, err)
		return nil
	}
	return ids
}

func (n *Node) sweep(e *engine, pending map[string]uint64) {
	if len(pending) == 0 || n.enter() != nil {
		return
	}
	for name, id := range pending {
		if e.live[id] {
			pending[name] = 0
		}
	}
	go func() {
		defer n.wg.Done()
		for name, id := range pending {
			if n.ctx.Err() != nil {
				return
			}
			n.resolve(e.domain, name, id, id != 0)
		}
	}()
}
