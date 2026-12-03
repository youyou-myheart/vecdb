package vector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStep1InternalHTTPClientAndMetricsGrouping(t *testing.T) {
	client := newInternalHTTPClient()
	tr, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", client.Transport)
	}
	if tr.MaxIdleConns < 512 || tr.MaxIdleConnsPerHost < 128 {
		t.Fatalf("unexpected transport pool limits: idle=%d perHost=%d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}
	if err := client.CheckRedirect(nil, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatalf("expected ErrUseLastResponse, got %v", err)
	}

	// Interleaved calls to metricText must emit each # TYPE family header once with grouped samples.
	var m metricText
	m.add("vecdb_a", "gauge", "a desc", `{id="1"}`, 1)
	m.add("vecdb_b", "counter", "b desc", `{id="1"}`, 10)
	m.add("vecdb_a", "gauge", "a desc", `{id="2"}`, 2)
	m.add("vecdb_b", "counter", "b desc", `{id="2"}`, 20)
	text := m.String()
	if strings.Count(text, "# TYPE vecdb_a gauge") != 1 || strings.Count(text, "# TYPE vecdb_b counter") != 1 {
		t.Fatalf("duplicate family headers in Prometheus output:\n%s", text)
	}
	idxA1 := strings.Index(text, `vecdb_a{id="1"} 1`)
	idxA2 := strings.Index(text, `vecdb_a{id="2"} 2`)
	idxBHeader := strings.Index(text, "# TYPE vecdb_b counter")
	if !(idxA1 < idxA2 && idxA2 < idxBHeader) {
		t.Fatalf("samples not grouped by family:\n%s", text)
	}
}

func TestStep1MutationSizeCapAndRebalanceCapacityScale(t *testing.T) {
	r, _ := newFakeRepo()
	hugePayload := map[string]string{"blob": strings.Repeat("x", dispatchBytes)}
	_, err := r.Mutate(context.Background(), "oversized", Mutation{RequestID: "req-huge", Vector: []float64{1, 0}, Payload: hugePayload}, false)
	if err == nil {
		t.Fatal("expected mutation exceeding dispatchBytes to be rejected")
	}

	// Verify normalized cost lets rebalance move partitions when worker capacity is 50
	// (old unnormalized cost*cost*0.01 blocked rebalancing when capacities were large).
	w1 := ClusterNode{ID: "w1", Capacity: 50}
	w2 := ClusterNode{ID: "w2", Capacity: 50}
	workers := []ClusterNode{w1, w2}
	var bindings []PartitionBinding
	targets := map[IndexPartitionID][]ClusterNode{}
	costs := map[IndexPartitionID]float64{}
	for i := 0; i < 40; i++ {
		id := IndexPartitionID(fmt.Sprintf("index-%04d", i))
		bindings = append(bindings, PartitionBinding{Index: id})
		targets[id] = []ClusterNode{w1}
		costs[id] = 1
	}
	loads := map[string]float64{"w1": 40, "w2": 0}
	if !improvePlacementInDomain(PartitionLayout{Bindings: bindings}, workers, targets, costs, loads, "node") {
		t.Fatal("expected rebalance to move partition from overloaded w1 to empty w2 at capacity=50")
	}
}

func TestStep1RouteCoolingAndVisibilityFastExit(t *testing.T) {
	root, _ := newFakeRepo()
	var badCalls, goodCalls atomic.Int32
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		badCalls.Add(1)
		w.WriteHeader(503)
		_, _ = w.Write([]byte(`{"code":"unavailable","error":"down"}`))
	}))
	defer badSrv.Close()
	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		goodCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"hits":[]}`))
	}))
	defer goodSrv.Close()

	badOwner := Ownership{Partition: "index-0000:r0", Node: "bad", Session: "s1", URL: badSrv.URL, Epoch: 1, Ready: true}
	goodOwner := Ownership{Partition: "index-0000:r1", Node: "good", Session: "s2", URL: goodSrv.URL, Epoch: 1, Ready: true}
	status := &ClusterStatus{
		ReplicaPlans: map[IndexPartitionID]ReplicaPlan{
			"index-0000": {Publisher: "index-0000:r0"},
		},
		ReplicaOwners: map[IndexPartitionID]ReplicaOwners{
			"index-0000": {Owners: []Ownership{badOwner, goodOwner}},
		},
	}
	c := &ClusterService{
		root:       root,
		client:     newInternalHTTPClient(),
		replicas:   2,
		unhealthy:  map[string]time.Time{},
		searchRoutes: searchRouteCache{
			state:    status,
			deadline: time.Now().Add(time.Minute),
		},
	}
	// Pre-cool badOwner; pass 1 must skip badOwner and hit goodOwner directly.
	c.markRoute(badOwner, true)
	p := remotePartition{cluster: c, id: "index-0000"}
	for i := 0; i < 4; i++ {
		if _, err := p.cachedRoutedCall(context.Background(), "search", Search{Vector: []float64{0, 0}, K: 1}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if badCalls.Load() != 0 || goodCalls.Load() != 4 {
		t.Fatalf("expected cooled route to be skipped: bad=%d good=%d", badCalls.Load(), goodCalls.Load())
	}

	// ErrNotVisible must exit immediately on the first call without 10 retries.
	var visCalls atomic.Int32
	visSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		visCalls.Add(1)
		w.WriteHeader(503)
		_, _ = w.Write([]byte(`{"code":"not_visible","error":"not visible"}`))
	}))
	defer visSrv.Close()
	visOwner := Ownership{Partition: "index-0000:r0", Node: "vis", Session: "s3", URL: visSrv.URL, Epoch: 1, Ready: true}
	c.searchRoutes.state = &ClusterStatus{
		ReplicaPlans:  map[IndexPartitionID]ReplicaPlan{"index-0000": {Publisher: "index-0000:r0"}},
		ReplicaOwners: map[IndexPartitionID]ReplicaOwners{"index-0000": {Owners: []Ownership{visOwner}}},
	}
	_, err := p.cachedRoutedCall(context.Background(), "search", Search{Vector: []float64{0, 0}, K: 1}, nil)
	if !errors.Is(err, ErrNotVisible) || visCalls.Load() != 1 {
		t.Fatalf("expected immediate ErrNotVisible after 1 call, got err=%v calls=%d", err, visCalls.Load())
	}
}

func TestStep2DispatchNoCrossIndexHOLBlocking(t *testing.T) {
	f := newGraphFixture(t)
	route := &ClusterRouting{Version: 1, Centers: [][]float64{{-10, 0}, {10, 0}}}
	layout := PartitionLayout{
		DataPartitions: 1,
		Routing:        route,
		Bindings: []PartitionBinding{
			{Index: "index-0000", Data: 0},
			{Index: "index-0001", Data: 0},
		},
	}
	f.r.routing = route
	// Track deliveries per target via a real HTTP server.
	var mu sync.Mutex
	receivedFast := 0
	var fastThrough uint64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req partitionRPC
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(400)
			return
		}
		if strings.HasPrefix(string(req.Partition), "index-0000") {
			// Simulate stalled/unavailable index-0000.
			w.WriteHeader(503)
			_, _ = w.Write([]byte(`{"code":"unavailable","error":"stalled"}`))
			return
		}
		// index-0001 accepts deliveries and advances its durable journal watermark.
		mu.Lock()
		if req.Delivery != nil {
			receivedFast += len(req.Delivery.Events)
			if req.Delivery.Through > fastThrough {
				fastThrough = req.Delivery.Through
			}
		}
		through := fastThrough
		mu.Unlock()
		// Persist source watermark in index-0001's journal head so dispatchSource sees durable progress.
		j1 := graphJournal{c: f.c, id: "index-0001"}
		tx, err := f.r.begin()
		if err == nil {
			h, _ := j1.headIn(f.ctx, tx)
			if h.Sources == nil {
				h.Sources = map[string]uint64{}
			}
			h.Sources["0"] = through
			_ = putJSON(tx, j1.key("head"), h)
			_ = tx.Commit(f.ctx)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	worker := ClusterNode{Roles: []string{RoleWorker}, ID: "w-hol", Session: "s-hol", URL: srv.URL, Capacity: 4}
	if err := f.c.Heartbeat(f.ctx, worker); err != nil {
		t.Fatal(err)
	}
	for _, idxID := range []IndexPartitionID{"index-0000", "index-0001"} {
		rep := replicaID(idxID, worker)
		plan := ReplicaPlan{Version: 1, Publisher: rep}
		tx, _ := f.r.begin()
		_ = putJSON(tx, f.c.planKey(idxID), plan)
		_ = tx.Commit(f.ctx)
		testAssignment(t, f.c, worker, rep)
		o, err := f.c.Acquire(f.ctx, rep, worker)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.c.Update(f.ctx, o, true, false); err != nil {
			t.Fatal(err)
		}
	}

	c := &ClusterService{
		root:        f.r,
		coordinator: f.c,
		objects:     f.objects,
		client:      newInternalHTTPClient(),
		PartitionedService: &PartitionedService{
			layout:    layout,
			data:      map[DataPartitionID]*Repository{0: f.r},
			dimension: 2,
		},
	}
	c.router = clusterRouter{IdentityPartitionRouter{layout}, route}
	if e := f.c.Schedule(f.ctx, f.master, sourceLayout(1), f.nodes); e != nil {
		t.Fatal(e)
	}
	a, err := f.c.Assignment(f.ctx, sourceID(0))
	if err != nil {
		t.Fatal(err)
	}
	var node ClusterNode
	for _, n := range f.nodes {
		if n.ID == a.Node {
			node = n
		}
	}
	owner, err := f.c.Acquire(f.ctx, sourceID(0), node)
	if err != nil {
		t.Fatal(err)
	}
	owner, err = f.c.Update(f.ctx, owner, true, false)
	if err != nil {
		t.Fatal(err)
	}

	// Write 1 event to index-0000 (which stays stalled!) and 620 events to index-0001 (> window limit 512).
	if _, err := f.r.Mutate(f.ctx, "stuck-0", Mutation{RequestID: "s0", Vector: []float64{-10, 0}}, false); err != nil {
		t.Fatal(err)
	}
	const fastEvents = 620
	for n := 0; n < fastEvents; n++ {
		if _, err := f.r.Mutate(f.ctx, fmt.Sprintf("fast-%d", n), Mutation{RequestID: fmt.Sprintf("f-%d", n), Vector: []float64{10, 0}}, false); err != nil {
			t.Fatal(err)
		}
	}

	// Run dispatchSource: index-0001 must drain both the initial 512-event window AND the read-ahead tail
	// beyond the window even though index-0000 never advances past 0!
	state := &dataDispatcher{owner: owner}
	for step := 0; step < 3; step++ {
		_ = c.dispatchSource(f.ctx, 0, state)
	}
	mu.Lock()
	gotFast, gotThrough := receivedFast, fastThrough
	mu.Unlock()
	if gotFast != fastEvents || gotThrough != fastEvents+1 {
		t.Fatalf("healthy index-0001 suffered HOL blocking: received=%d/%d through=%d", gotFast, fastEvents, gotThrough)
	}
	if state.completed != 0 {
		t.Fatalf("global source watermark must stay at 0 while index-0000 is stalled, got %d", state.completed)
	}
}

func TestStep2CrossClusterUpdateTargetedTombstone(t *testing.T) {
	ctx := context.Background()
	route := &ClusterRouting{Version: 1, Centers: [][]float64{{-10, 0}, {10, 0}}}

	// 1) Plain TxnKV: verify PreviousIndex is populated on cross-cluster move.
	rPlain, _ := newFakeRepo()
	rPlain.routing = route
	if _, err := rPlain.Mutate(ctx, "mover", Mutation{RequestID: "r1", Vector: []float64{-10, 0}}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := rPlain.Mutate(ctx, "mover", Mutation{RequestID: "r2", Vector: []float64{10, 0}}, false); err != nil {
		t.Fatal(err)
	}
	batch, err := rPlain.ReadEvents(ctx, 0, 0, 10)
	if err != nil || len(batch.Events) != 2 {
		t.Fatalf("plain read failed: %+v %v", batch, err)
	}
	if batch.Events[0].PreviousIndex != "" || batch.Events[1].PreviousIndex != "index-0000" {
		t.Fatalf("unexpected plain PreviousIndex: e0=%q e1=%q", batch.Events[0].PreviousIndex, batch.Events[1].PreviousIndex)
	}

	// 2) End-to-end routed commit on index-0000 WITHOUT calling scrub:
	//    event 2 with PreviousIndex=="index-0000" must tombstone "mover" on index-0000 immediately.
	f, c, o := routedFixture(t)
	c.layout.Routing.Centers = [][]float64{{-10, 0}, {10, 0}}
	f.r.routing = c.layout.Routing
	a, b := f.services[0], f.services[1]

	if _, err := f.r.Mutate(ctx, "mover", Mutation{RequestID: "m1", Vector: []float64{-10, 0}}, false); err != nil {
		t.Fatal(err)
	}
	if err := a.graphReplica.enqueue(ctx, deliveryFor(t, f, o, 0)); err != nil {
		t.Fatal(err)
	}
	if err := a.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if r := a.Index.records["mover"]; r.Deleted || r.Revision != 1 {
		t.Fatalf("expected mover@rev1 live on index-0000, got %+v", r)
	}

	// Move record to cluster 1 ([10, 0]) -> PreviousIndex == "index-0000".
	if _, err := f.r.Mutate(ctx, "mover", Mutation{RequestID: "m2", Vector: []float64{10, 0}}, false); err != nil {
		t.Fatal(err)
	}
	q2 := deliveryFor(t, f, o, 1)
	if len(q2.Events) != 1 || q2.Events[0].PreviousIndex != "index-0000" {
		t.Fatalf("expected PreviousIndex=index-0000 in delivery, got %+v", q2.Events)
	}
	if err := a.graphReplica.enqueue(ctx, q2); err != nil {
		t.Fatal(err)
	}
	if err := a.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	// WITHOUT calling scrub, index-0000 must already hold tombstone rev 2!
	if r := a.Index.records["mover"]; !r.Deleted || r.Revision != 2 {
		t.Fatalf("expected immediate tombstone mover@rev2 on index-0000, got %+v", r)
	}
	// Follower replica b must also converge cleanly via reference log without errors.
	if err := b.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	equalGraph(t, a.Index, b.Index)

	// 3) PartitionedService.SearchContext filters stale hits older than q.MinVisible.Revision.
	idx0, err := NewHNSWIndex(2, DefaultIndexConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer idx0.graph.Close()
	idx1, err := NewHNSWIndex(2, DefaultIndexConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer idx1.graph.Close()
	_ = idx0.Apply([]Record{{ID: "mover", Revision: 1, Vector: []float64{-10, 0}}})
	_ = idx1.Apply([]Record{{ID: "mover", Revision: 2, Vector: []float64{10, 0}}})
	psLayout := PartitionLayout{
		Routing:  route,
		Bindings: []PartitionBinding{{Index: "index-0000"}, {Index: "index-0001"}},
	}
	ps := &PartitionedService{
		dimension: 2,
		layout:    psLayout,
		router:    clusterRouter{IdentityPartitionRouter{psLayout}, route},
		indexes: map[IndexPartitionID]PartitionIndex{
			"index-0000": &Service{Index: idx0},
			"index-0001": &Service{Index: idx1},
		},
	}
	// Query near [-10, 0] (which fans out to index-0000 where stale rev1 sits, while MinVisible
	// checks index-0001 where rev2 sits) must NOT return stale rev1!
	hits, err := ps.SearchContext(ctx, Search{
		Vector:          []float64{-10, 0},
		K:               1,
		MinVisible:      &Token{ID: "mover", Revision: 2},
		visibilityIndex: "index-0001",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hits {
		if h.ID == "mover" && h.Revision < 2 {
			t.Fatalf("returned stale cross-cluster hit: %+v", h)
		}
	}
}

func TestStep3InlineFilteredHNSWSelectiveAndStaleNodes(t *testing.T) {
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 32
	idx, err := NewHNSWIndex(16, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.graph.Close()
	exact := NewIndex(16)

	rng := rand.New(rand.NewSource(123))
	const total = 4000
	recs := make([]Record, total)
	for i := 0; i < total; i++ {
		v := make([]float64, 16)
		for d := range v {
			v[d] = rng.NormFloat64()
		}
		// 2.5% selective filter: 100 matching records (> ExactThreshold 32).
		tag := "other"
		if i%40 == 0 {
			tag = "rare"
		}
		recs[i] = Record{ID: fmt.Sprintf("r-%04d", i), Revision: 1, Vector: v, Payload: map[string]string{"tag": tag}}
	}
	if err := idx.Apply(recs); err != nil {
		t.Fatal(err)
	}
	_ = exact.Apply(recs)

	q := Search{Vector: recs[0].Vector, K: 10, Filter: map[string]string{"tag": "rare"}}
	hits, stats, err := idx.SearchWithStats(q)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Plan != "hnsw" || stats.Fallback {
		t.Fatalf("expected inline filtered HNSW without fallback, got %+v", stats)
	}
	if len(hits) != 10 {
		t.Fatalf("expected 10 hits, got %d", len(hits))
	}
	for _, h := range hits {
		if h.Payload["tag"] != "rare" {
			t.Fatalf("returned non-matching hit: %+v", h)
		}
	}
	wantHits, err := exact.Search(q)
	if err != nil {
		t.Fatal(err)
	}
	wantSet := map[string]bool{}
	for _, h := range wantHits {
		wantSet[h.ID] = true
	}
	overlap := 0
	for _, h := range hits {
		if wantSet[h.ID] {
			overlap++
		}
	}
	if overlap < 9 {
		t.Fatalf("low inline filtered recall@10: %d/10", overlap)
	}

	// Mutate 50% of records (creating heavy stale nodes) and verify liveBits skips all stale/deleted nodes.
	updates := make([]Record, 0, total/2)
	for i := 0; i < total; i += 2 {
		r := recs[i]
		r.Revision = 2
		if i%80 == 0 {
			r.Deleted = true
			r.Vector = nil
		}
		updates = append(updates, r)
	}
	if err := idx.Apply(updates); err != nil {
		t.Fatal(err)
	}
	hits2, stats2, err := idx.SearchWithStats(Search{Vector: recs[1].Vector, K: 10})
	if err != nil || stats2.Plan != "hnsw" || len(hits2) != 10 {
		t.Fatalf("unfiltered search with stale nodes failed: len=%d stats=%+v err=%v", len(hits2), stats2, err)
	}
	for _, h := range hits2 {
		if idx.records[h.ID].Deleted || idx.records[h.ID].Revision != h.Revision {
			t.Fatalf("returned stale/deleted hit: %+v", h)
		}
	}
}

func TestStep3MetricsIPAndCosineParityAndReplication(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	const n = 400
	const dim = 16
	recs := make([]Record, n)
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		for d := range v {
			v[d] = rng.NormFloat64() * float64(1+(i%5))
		}
		recs[i] = Record{ID: fmt.Sprintf("v-%04d", i), Revision: 1, Vector: v, Payload: map[string]string{"g": fmt.Sprint(i % 4)}}
	}

	for _, metric := range []string{MetricIP, MetricCosine} {
		t.Run(metric, func(t *testing.T) {
			cfg := DefaultIndexConfig()
			cfg.Metric = metric
			cfg.ExactThreshold = 32
			leader, err := NewHNSWIndex(dim, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer leader.graph.Close()
			follower, err := NewHNSWIndex(dim, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer follower.graph.Close()
			exact, err := NewExactIndexWithMetric(dim, metric)
			if err != nil {
				t.Fatal(err)
			}
			_ = exact.Apply(recs)

			// Apply first half directly, second half via GenerateDelta -> ApplyDelta to verify replication!
			if err := leader.Apply(recs[:200]); err != nil {
				t.Fatal(err)
			}
			snap, err := leader.ExportState()
			if err != nil {
				t.Fatal(err)
			}
			restored, err := RestoreHNSW(snap)
			if err != nil {
				t.Fatal(err)
			}
			defer restored.graph.Close()
			follower.graph.Close()
			follower = restored

			delta, err := leader.GenerateDelta(recs[200:])
			if err != nil {
				t.Fatal(err)
			}
			if err := leader.PrepareDelta(delta); err != nil {
				t.Fatal(err)
			}
			if err := leader.ApplyDelta(delta, false); err != nil {
				t.Fatal(err)
			}
			if err := follower.ApplyDelta(delta, false); err != nil {
				t.Fatal(err)
			}

			q := Search{Vector: recs[7].Vector, K: 10}
			want, err := exact.Search(q)
			if err != nil {
				t.Fatal(err)
			}
			gotLeader, stats, err := leader.SearchWithStats(q)
			if err != nil || stats.Plan != "hnsw" {
				t.Fatalf("leader search failed: stats=%+v err=%v", stats, err)
			}
			gotFollower, err := follower.Search(q)
			if err != nil {
				t.Fatal(err)
			}
			if len(gotLeader) != 10 || len(gotFollower) != 10 {
				t.Fatalf("unexpected hit counts: leader=%d follower=%d", len(gotLeader), len(gotFollower))
			}
			for j := range gotLeader {
				if gotLeader[j].ID != gotFollower[j].ID || math.Abs(gotLeader[j].Distance-gotFollower[j].Distance) > 1e-9 {
					t.Fatalf("leader/follower mismatch at %d: %+v vs %+v", j, gotLeader[j], gotFollower[j])
				}
			}
			wantIDs := map[string]bool{}
			for _, h := range want {
				wantIDs[h.ID] = true
			}
			hits := 0
			for _, h := range gotLeader {
				if wantIDs[h.ID] {
					hits++
				}
			}
			if hits < 9 {
				t.Fatalf("low %s recall@10: %d/10 (got=%v want=%v)", metric, hits, gotLeader[:3], want[:3])
			}
		})
	}
}

func TestStep3QuantizationF32AndSQ8(t *testing.T) {
	rng := rand.New(rand.NewSource(2026))
	const n = 400
	const dim = 32
	recs := make([]Record, n)
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		for d := range v {
			v[d] = rng.NormFloat64()
		}
		recs[i] = Record{ID: fmt.Sprintf("q-%04d", i), Revision: 1, Vector: v, Payload: map[string]string{"bucket": fmt.Sprint(i % 5)}}
	}

	for _, tc := range []struct {
		metric string
		quant  string
		minRec int
	}{
		{MetricL2, QuantF32, 9},
		{MetricL2, QuantSQ8, 8},
		{MetricCosine, QuantF32, 9},
		{MetricCosine, QuantSQ8, 8},
	} {
		t.Run(tc.metric+"-"+tc.quant, func(t *testing.T) {
			cfg := DefaultIndexConfig()
			cfg.Metric = tc.metric
			cfg.Quantization = tc.quant
			cfg.ExactThreshold = 32
			idx, err := NewHNSWIndex(dim, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer idx.graph.Close()
			exact, err := NewExactIndexWithMetric(dim, tc.metric)
			if err != nil {
				t.Fatal(err)
			}
			_ = exact.Apply(recs)

			if err := idx.Apply(recs[:300]); err != nil {
				t.Fatal(err)
			}
			// Verify Go-side float64 vector duplication is eliminated!
			if len(idx.records["q-0000"].Vector) != 0 {
				t.Fatalf("expected nil Go float64 vector in %s mode, got len=%d", tc.quant, len(idx.records["q-0000"].Vector))
			}

			// Test delta generation, prepare (forward+reverse), and apply in quantized mode.
			d, err := idx.GenerateDelta(recs[300:])
			if err != nil {
				t.Fatal(err)
			}
			if err := idx.PrepareDelta(d); err != nil {
				t.Fatal(err)
			}
			if err := idx.ApplyDelta(d, false); err != nil {
				t.Fatal(err)
			}

			// Verify search accuracy against float64 exact oracle.
			q := Search{Vector: recs[15].Vector, K: 10}
			want, _ := exact.Search(q)
			got, stats, err := idx.SearchWithStats(q)
			if err != nil || stats.Plan != "hnsw" || len(got) != 10 {
				t.Fatalf("search failed: stats=%+v len=%d err=%v", stats, len(got), err)
			}
			wantSet := map[string]bool{}
			for _, h := range want {
				wantSet[h.ID] = true
			}
			overlap := 0
			for _, h := range got {
				if wantSet[h.ID] {
					overlap++
				}
			}
			if overlap < tc.minRec {
				t.Fatalf("low recall@10 for %s/%s: %d/10", tc.metric, tc.quant, overlap)
			}

			// Verify ExportState -> RestoreHNSW, Snapshot, Rebuild, and probeRecall all succeed.
			snap, err := idx.ExportState()
			if err != nil {
				t.Fatal(err)
			}
			if len(snap.Records) != n || len(snap.Records[0].Vector) != dim {
				t.Fatalf("ExportState must materialize record vectors, got len=%d", len(snap.Records))
			}
			restored, err := RestoreHNSW(snap)
			if err != nil {
				t.Fatal(err)
			}
			defer restored.graph.Close()
			if len(restored.records["q-0000"].Vector) != 0 {
				t.Fatal("RestoreHNSW leaked float64 vectors in quantized mode")
			}
			if err := restored.Rebuild(context.Background()); err != nil {
				t.Fatal(err)
			}
			if res, err := restored.probeRecall(context.Background(), nil); err != nil || res.Queries == 0 {
				t.Fatalf("probeRecall failed on quantized index: res=%+v err=%v", res, err)
			}
		})
	}
}

func BenchmarkFilteredInlineHNSW(b *testing.B) {
	records := dataset(10000, 128)
	cfg := DefaultIndexConfig()
	cfg.ExactThreshold = 64
	idx, err := NewHNSWIndex(128, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer idx.graph.Close()
	if err := idx.Apply(records); err != nil {
		b.Fatal(err)
	}
	// group="3" matches 10% (1000/10000) -> exercises inline filtered HNSW!
	q10 := Search{Vector: records[3].Vector, K: 10, Filter: map[string]string{"group": "3"}}
	b.Run("hnsw-filtered-10pct", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _ = idx.Search(q10)
		}
	})
	cfgSQ8 := cfg
	cfgSQ8.Quantization = QuantSQ8
	idxSQ8, _ := NewHNSWIndex(128, cfgSQ8)
	defer idxSQ8.graph.Close()
	_ = idxSQ8.Apply(records)
	qUnf := Search{Vector: records[100].Vector, K: 10}
	b.Run("hnsw-sq8-unfiltered", func(b *testing.B) {
		b.ReportAllocs()
		for j := 0; j < b.N; j++ {
			_, _ = idxSQ8.Search(qUnf)
		}
	})
}
