package vector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	tikverr "github.com/tikv/client-go/v2/error"
)

var ErrFenced = errors.New("partition ownership expired or superseded")

type ClusterNode struct {
	WriteEndpoint     string               `json:"write_endpoint,omitempty"`
	HostID            string               `json:"host_id,omitempty"`
	Zone              string               `json:"zone,omitempty"`
	MemoryBudgetBytes uint64               `json:"memory_budget_bytes,omitempty"`
	Capacity          float64              `json:"capacity,omitempty"`
	Load              map[string]ShardLoad `json:"load,omitempty"`
	Draining          bool                 `json:"draining,omitempty"`
	Roles             []string             `json:"roles"`
	ID                string               `json:"id"`
	Session           string               `json:"session"`
	URL               string               `json:"url"`
	Expires           int64                `json:"expires_ms"`
}
type Ownership struct {
	WriteEndpoint string           `json:"write_endpoint,omitempty"`
	Phase         string           `json:"phase,omitempty"`
	LastError     string           `json:"last_error,omitempty"`
	Offset        uint64           `json:"offset,omitempty"`
	GraphPosition *GraphPosition   `json:"graph_position,omitempty"`
	Partition     IndexPartitionID `json:"partition"`
	Node          string           `json:"node"`
	Session       string           `json:"session"`
	URL           string           `json:"url"`
	Epoch         uint64           `json:"epoch"`
	Expires       int64            `json:"expires_ms"`
	Ready         bool             `json:"ready"`
	Released      bool             `json:"released,omitempty"`
}
type Coordinator struct {
	rawGraph           graphRawClient
	leaseReads         bool
	holdReleasedLeases bool
	referenceLogs      bool
	data               map[DataPartitionID]*Repository
	failureDomain      string
	loadBalance        bool
	balanceCooldown    time.Duration
	root               *Repository
	ttl                int64
}

func (c *Coordinator) nodeKey(id string) []byte {
	return []byte(c.root.Prefix + "cluster/nodes/" + hex.EncodeToString([]byte(id)))
}

// PD's timestamp physical component, not the worker's wall clock.
func txnMillis(tx transactionAPI) int64 { return int64(tx.StartTS() >> 18) }
func putJSON(tx transactionAPI, key []byte, value any) error {
	b, e := json.Marshal(value)
	if e != nil {
		return e
	}
	return tx.Set(key, b)
}
func validateNode(n ClusterNode) error {
	if len(n.HostID) > 128 || len(n.Zone) > 128 || strings.TrimSpace(n.HostID) != n.HostID || strings.TrimSpace(n.Zone) != n.Zone {
		return errors.New("invalid failure domain label")
	}
	u, e := url.Parse(n.URL)
	if e != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return errors.New("invalid advertised HTTP origin")
	}
	if n.ID == "" || len(n.ID) > 128 || n.Session == "" {
		return errors.New("invalid node identity")
	}
	return nil
}
func (c *Coordinator) Heartbeat(ctx context.Context, node ClusterNode) error {
	if e := validateNode(node); e != nil {
		return e
	}
	tx, e := c.root.begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	now := txnMillis(tx)
	b, e := tx.Get(ctx, c.nodeKey(node.ID))
	if e == nil {
		var old ClusterNode
		if e = json.Unmarshal(b, &old); e != nil {
			return e
		}
		if old.Session == node.Session && (old.HostID != node.HostID || old.Zone != node.Zone) {
			return errors.New("failure domain labels cannot change within a node session")
		}
		if old.Session != node.Session && old.Expires > now {
			return ErrConflict
		}
	} else if !tikverr.IsErrNotFound(e) {
		return e
	}
	node.Expires = now + c.ttl
	if e = putJSON(tx, c.nodeKey(node.ID), node); e != nil {
		return e
	}
	return tx.Commit(ctx)
}
func (c *Coordinator) Nodes(ctx context.Context) ([]ClusterNode, error) {
	tx, e := c.root.begin()
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	return c.nodesIn(ctx, tx)
}
func (c *Coordinator) nodesIn(ctx context.Context, tx transactionAPI) ([]ClusterNode, error) {
	now := txnMillis(tx)
	prefix := c.root.Prefix + "cluster/nodes/"
	it, e := tx.Iter([]byte(prefix), []byte(c.root.Prefix+"cluster/nodes0"))
	if e != nil {
		return nil, e
	}
	defer it.Close()
	nodes := []ClusterNode{}
	scanned := 0
	for it.Valid() {
		if e = ctx.Err(); e != nil {
			return nil, e
		}
		scanned++
		if scanned > 16384 {
			return nil, errors.New("node registry scan limit")
		}
		var n ClusterNode
		if e = json.Unmarshal(it.Value(), &n); e != nil {
			return nil, e
		}
		if e = validateNode(n); e != nil {
			return nil, e
		}
		if n.Expires > now {
			if len(nodes) >= 1024 {
				return nil, errors.New("node registry limit")
			}
			nodes = append(nodes, n)
		}
		if e = it.Next(); e != nil {
			return nil, e
		}
	}
	sort.Slice(nodes, func(a, b int) bool { return nodes[a].ID < nodes[b].ID })
	return nodes, nil
}

// CleanupRegistry deletes expired session-scoped replica owners, orphaned
// replica assignments, and expired node records so cluster/ metadata stays
// bounded across restarts and rebalances. Non-replica leases (_master, data-*,
// single-replica index-*) are never deleted because they carry monotonic epochs.
func (c *Coordinator) CleanupRegistry(ctx context.Context, leader Ownership, layout PartitionLayout, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tx, e := c.root.begin()
	if e != nil {
		return 0, e
	}
	defer tx.Rollback()
	if e = c.Fence(leader)(ctx, tx); e != nil {
		return 0, e
	}
	now := txnMillis(tx)
	cutoff := now - c.ttl
	referenced := map[IndexPartitionID]bool{}
	for _, b := range layout.Bindings {
		p, err := c.planIn(ctx, tx, b.Index)
		if err != nil {
			if tikverr.IsErrNotFound(err) {
				continue
			}
			return 0, err
		}
		for _, a := range p.Desired {
			referenced[a.Partition] = true
		}
		for _, a := range p.Serving {
			referenced[a.Partition] = true
		}
		if p.Publisher != "" {
			referenced[p.Publisher] = true
		}
		if p.TaskID != "" {
			var task MigrationTask
			if err = readJSON(ctx, tx, c.taskKey(p.TaskID), &task); err == nil {
				if task.Stage != MigrationCompleted && task.Stage != MigrationSuperseded {
					for _, a := range task.Source {
						referenced[a.Partition] = true
					}
					for _, a := range task.Target {
						referenced[a.Partition] = true
					}
				}
			} else if !tikverr.IsErrNotFound(err) {
				return 0, err
			}
		}
	}
	deleted := 0
	// 1. Delete expired unreferenced session-scoped replica owners (containing "~").
	ownerPrefix := c.root.Prefix + "cluster/owners/"
	it, e := tx.Iter([]byte(ownerPrefix), []byte(ownerPrefix+"\xff"))
	if e != nil {
		return 0, e
	}
	for it.Valid() && deleted < limit {
		if e = ctx.Err(); e != nil {
			it.Close()
			return 0, e
		}
		var o Ownership
		if err := json.Unmarshal(it.Value(), &o); err == nil {
			if strings.Contains(string(o.Partition), "~") && o.Expires <= cutoff && !referenced[o.Partition] {
				if e = tx.Delete(append([]byte{}, it.Key()...)); e != nil {
					it.Close()
					return 0, e
				}
				deleted++
			}
		}
		if e = it.Next(); e != nil {
			it.Close()
			return 0, e
		}
	}
	it.Close()

	// 2. Delete orphaned session-scoped replica assignments (containing "~").
	assignPrefix := c.root.Prefix + "cluster/assignments/"
	it, e = tx.Iter([]byte(assignPrefix), []byte(assignPrefix+"\xff"))
	if e != nil {
		return 0, e
	}
	for it.Valid() && deleted < limit {
		if e = ctx.Err(); e != nil {
			it.Close()
			return 0, e
		}
		part := IndexPartitionID(strings.TrimPrefix(string(it.Key()), assignPrefix))
		if strings.Contains(string(part), "~") && !referenced[part] {
			o, err := c.readOwner(ctx, tx, part)
			if tikverr.IsErrNotFound(err) || (err == nil && o.Expires <= cutoff) {
				if e = tx.Delete(append([]byte{}, it.Key()...)); e != nil {
					it.Close()
					return 0, e
				}
				deleted++
			} else if err != nil {
				it.Close()
				return 0, err
			}
		}
		if e = it.Next(); e != nil {
			it.Close()
			return 0, e
		}
	}
	it.Close()

	// 3. Delete expired node records past the grace period.
	nodePrefix := c.root.Prefix + "cluster/nodes/"
	it, e = tx.Iter([]byte(nodePrefix), []byte(c.root.Prefix+"cluster/nodes0"))
	if e != nil {
		return 0, e
	}
	for it.Valid() && deleted < limit {
		if e = ctx.Err(); e != nil {
			it.Close()
			return 0, e
		}
		var n ClusterNode
		if err := json.Unmarshal(it.Value(), &n); err == nil && n.Expires <= cutoff {
			if e = tx.Delete(append([]byte{}, it.Key()...)); e != nil {
				it.Close()
				return 0, e
			}
			deleted++
		}
		if e = it.Next(); e != nil {
			it.Close()
			return 0, e
		}
	}
	it.Close()

	if deleted == 0 {
		return 0, nil
	}
	return deleted, tx.Commit(ctx)
}
func preferredOwner(id IndexPartitionID, nodes []ClusterNode) string {
	winner := ""
	best := ""
	for _, n := range nodes {
		h := sha256.Sum256([]byte(string(id) + "\x00" + n.ID))
		score := hex.EncodeToString(h[:])
		if score > best {
			best = score
			winner = n.ID
		}
	}
	return winner
}
func (r *Repository) ensureMode(ctx context.Context, cluster bool) error {
	tx, e := r.begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	key := []byte(r.Prefix + "cluster-mode")
	b, e := tx.Get(ctx, key)
	if e == nil {
		if string(b) != "v2-master" || !cluster {
			return errors.New("namespace requires cluster mode")
		}
		return nil
	}
	if !tikverr.IsErrNotFound(e) {
		return e
	}
	if !cluster {
		return nil
	}
	if e = tx.Set(key, []byte("v2-master")); e != nil {
		return e
	}
	if e = tx.Set([]byte(r.Prefix+"schema"), []byte(fmt.Sprintf("v5:dimension=%d:metric=l2:cluster-master=1", r.Dimension)+dataLogSchemaSuffix)); e != nil {
		return e
	}
	return tx.Commit(ctx)
}
