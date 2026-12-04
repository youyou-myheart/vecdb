package vector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	tikverr "github.com/tikv/client-go/v2/error"
	"math"
	"reflect"
	"strings"
)

// ClusterRouting describes semantic centroid routing for a namespace.
// Version 1 uses immutable position-indexed Centers (1..64); Version 2+ uses
// stable ClusterShards (1..4096) with online Split/Merge lifecycle states.
type ClusterRouting struct {
	Version     uint64         `json:"version"`
	Metric      string         `json:"metric,omitempty"`
	NextShardID uint64         `json:"next_shard_id,omitempty"`
	Centers     [][]float64    `json:"centers,omitempty"`
	Shards      []ClusterShard `json:"shards,omitempty"`
}

func (r *ClusterRouting) IsDynamic() bool {
	return r != nil && (len(r.Shards) > 0 || r.Version >= 2)
}

func (r *ClusterRouting) validate(d int) error {
	if r == nil {
		return errors.New("missing cluster routing")
	}
	if !validMetric(r.Metric) {
		return errors.New("unsupported routing metric")
	}
	if r.IsDynamic() {
		return r.validateDynamic(d)
	}
	if r.Version != 1 || len(r.Centers) < 1 || len(r.Centers) > 64 {
		return errors.New("routing requires version=1 and 1..64 centers")
	}
	for _, v := range r.Centers {
		if e := ValidateVector(v, d); e != nil {
			return e
		}
	}
	return nil
}
func (r *ClusterRouting) target(v []float64) IndexPartitionID {
	if r.IsDynamic() {
		return r.targetDynamic(v)
	}
	best, distance := 0, math.Inf(1)
	for n, c := range r.Centers {
		score := metricDistance(r.Metric, v, c)
		if score < distance {
			best, distance = n, score
		}
	}
	return IndexPartitionID(fmt.Sprintf("index-%04d", best))
}
func sourceID(d DataPartitionID) IndexPartitionID {
	return IndexPartitionID(fmt.Sprintf("data-%04d", d))
}
func sourceLayout(n int) PartitionLayout {
	l := PartitionLayout{}
	for d := 0; d < n; d++ {
		l.Bindings = append(l.Bindings, PartitionBinding{DataPartitionID(d), sourceID(DataPartitionID(d))})
	}
	return l
}

type clusterRouter struct {
	IdentityPartitionRouter
	route *ClusterRouting
}

func (r clusterRouter) IndexForRecord(_ DataPartitionID, v Record) (IndexPartitionID, error) {
	if len(v.Vector) == 0 {
		return "", errors.New("cluster routing requires the event vector")
	}
	return r.route.target(v.Vector), nil
}

// Default fresh routed collections to RawKV. A running collection always
// opens its recorded format, including legacy layouts without a mode key.
func (r *Repository) preferRawData(ctx context.Context) (bool, error) {
	tx, err := r.begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	mode, err := tx.Get(ctx, []byte(r.Prefix+"cluster-mode"))
	if err == nil {
		return strings.HasSuffix(strings.TrimSuffix(string(mode), "-graph-raw-v1"), "-data-raw-v1"), nil
	}
	if !tikverr.IsErrNotFound(err) {
		return false, err
	}
	_, err = tx.Get(ctx, []byte(r.Prefix+"partition-layout"))
	if tikverr.IsErrNotFound(err) {
		return true, nil
	}
	return false, err
}

func (r *Repository) ensureRoutedLayout(ctx context.Context, n int, route *ClusterRouting, scheduler, domain string, retention bool) (PartitionLayout, error) {
	return r.ensureRoutedLayoutWithBackend(ctx, n, route, scheduler, domain, retention, false, false)
}

func (r *Repository) ensureRoutedLayoutWithBackend(ctx context.Context, n int, route *ClusterRouting, scheduler, domain string, retention, rawBackend, rawGraph bool) (PartitionLayout, error) {
	raw, _ := json.Marshal(route)
	var frozen ClusterRouting
	if e := json.Unmarshal(raw, &frozen); e != nil {
		return PartitionLayout{}, e
	}
	route = &frozen
	l := PartitionLayout{Version: 2, Epoch: route.Version, Hash: "sha256-be64-v1", DataPartitions: n, Routing: route}
	if n < 1 || n > 64 {
		return l, errors.New("data partitions must be 1..64")
	}
	if e := route.validate(r.Dimension); e != nil {
		return l, e
	}
	for i := range route.Centers {
		l.Bindings = append(l.Bindings, PartitionBinding{Data: -1, Index: IndexPartitionID(fmt.Sprintf("index-%04d", i))})
	}
	tx, e := r.begin()
	if e != nil {
		return l, e
	}
	defer tx.Rollback()
	key := []byte(r.Prefix + "partition-layout")
	raw, e = tx.Get(ctx, key)
	hasLayout := e == nil
	if hasLayout {
		var old PartitionLayout
		if e = json.Unmarshal(raw, &old); e != nil {
			return l, e
		}
		if !reflect.DeepEqual(old, l) {
			return l, errors.New("immutable clustered layout mismatch; use a fresh namespace")
		}
	} else if !tikverr.IsErrNotFound(e) {
		return l, e
	} else {
		head, err := r.logHead(ctx, tx)
		if err != nil {
			return l, err
		}
		if head != 0 {
			return l, errors.New("cluster routing requires a fresh namespace")
		}
		if e = putJSON(tx, key, l); e != nil {
			return l, e
		}
	}
	previous := fmt.Sprintf("v14-cluster-routing-lease-%s-%s-retention=%t", scheduler, domain, retention)
	mode := previous + "-owner-append-v1"
	if rawBackend {
		mode += "-data-raw-v1"
	} else {
		mode += "-data-wal-v1"
	}
	previousBackendMode := mode
	if rawGraph {
		mode += "-graph-raw-v1"
	}
	key = []byte(r.Prefix + "cluster-mode")
	raw, e = tx.Get(ctx, key)
	if e == nil && string(raw) != mode {
		upgradeGraph := rawGraph && string(raw) == previousBackendMode
		upgradeTxn := !rawBackend && (string(raw) == previous || string(raw) == previous+"-owner-append-v1")
		if !upgradeGraph && !upgradeTxn {
			if rawBackend {
				return l, errors.New("DATA_BACKEND=raw requires a fresh namespace")
			}
			return l, errors.New("incompatible cluster routing protocol")
		}
		nodes, err := (&Coordinator{root: r}).nodesIn(ctx, tx)
		if err != nil {
			return l, err
		}
		if len(nodes) > 0 {
			return l, errors.New("stop all old cluster processes and wait for node leases to expire before upgrading data writers")
		}
	}
	if e != nil && !tikverr.IsErrNotFound(e) {
		return l, e
	}
	if e != nil && rawBackend && hasLayout {
		return l, errors.New("DATA_BACKEND=raw requires a fresh namespace")
	}
	if e = tx.Set(key, []byte(mode)); e != nil {
		return l, e
	}
	return l, tx.Commit(ctx)
}
func (c *ClusterService) indexRepository(id IndexPartitionID) *Repository {
	r := *c.root
	r.Prefix = c.root.Prefix + "index/" + string(id) + "/"
	r.IndexPrefix = r.Prefix
	return &r
}
