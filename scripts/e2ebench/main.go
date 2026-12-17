// e2ebench runs reproducible multi-stack 40,000+ QPS end-to-end load tests
// covering:
//   - engine: zero-copy mmap SealedSegment + online-split DynamicShardedIndex
//   - grpc:   Go SDK -> TCP gRPC/HTTP2 -> rpcserver (auth/protobuf) -> DynamicShardedIndex
//   - http:   TCP Keep-Alive HTTP/JSON -> Multi-Tenant RBAC/Quota -> CollectionManager
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "example.com/vector-storage/api/vectorstore/v1"
	"example.com/vector-storage/internal/rpcserver"
	"example.com/vector-storage/internal/vector"
	sdk "example.com/vector-storage/sdk/go"
)

type benchConfig struct {
	mode              string
	qps               int
	duration          time.Duration
	records           int
	dim               int
	ef                int
	workers           int
	clients           int
	tenants           int
	quant             string
	asJSON            bool
	grpcAddr          string
	httpAddr          string
	token             string
	verifyOnly        bool
	writeWorkers      int
	writeBatchWorkers int
	writeBatchSize    int
	writeOnly         bool
}

type scenarioResult struct {
	Name      string  `json:"name"`
	TargetQPS int     `json:"target_qps"`
	ActualQPS float64 `json:"actual_qps"`
	Total     int64   `json:"total"`
	Errors    int64   `json:"errors"`
	P50US     float64 `json:"p50_us"`
	P95US     float64 `json:"p95_us"`
	P99US     float64 `json:"p99_us"`
	P999US    float64 `json:"p999_us"`
	GCCycles  uint32  `json:"gc_cycles"`
	GCPauseMS float64 `json:"gc_pause_ms"`
	HeapMB    float64 `json:"heap_mb"`
}

func (r scenarioResult) String() string {
	return fmt.Sprintf(
		"%-52s | target=%5d | actual=%8.0f QPS | errs=%d | P50=%7v P95=%7v P99=%7v P99.9=%7v | GC=%d (%.1fms) Heap=%.1fMB",
		r.Name, r.TargetQPS, r.ActualQPS, r.Errors,
		time.Duration(r.P50US*1000).Round(time.Microsecond),
		time.Duration(r.P95US*1000).Round(time.Microsecond),
		time.Duration(r.P99US*1000).Round(time.Microsecond),
		time.Duration(r.P999US*1000).Round(time.Microsecond),
		r.GCCycles, r.GCPauseMS, r.HeapMB,
	)
}

func runPaced(name string, targetQPS, workers int, dur time.Duration, fn func(w, seq int) error) scenarioResult {
	if workers < 1 {
		workers = 1
	}
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)

	var total, errs atomic.Int64
	perLat := make([][]int64, workers)
	capPer := 25000
	for i := range perLat {
		perLat[i] = make([]int64, 0, capPer)
	}
	start := time.Now()
	deadline := start.Add(dur)
	var interval time.Duration
	if targetQPS > 0 {
		interval = time.Duration(float64(time.Second) * float64(workers) / float64(targetQPS))
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(wid int) {
			defer wg.Done()
			lats := perLat[wid]
			seq := 0
			nextAt := start.Add(time.Duration(wid) * interval / time.Duration(workers))
			for {
				now := time.Now()
				if now.After(deadline) {
					break
				}
				if interval > 0 && now.Before(nextAt) {
					if wait := nextAt.Sub(now); wait > 200*time.Microsecond {
						time.Sleep(wait - 100*time.Microsecond)
					}
					for time.Now().Before(nextAt) {
					}
				}
				t0 := time.Now()
				err := fn(wid, seq)
				el := time.Since(t0).Nanoseconds()
				if err != nil {
					errs.Add(1)
				}
				total.Add(1)
				if len(lats) < capPer {
					lats = append(lats, el)
				}
				seq++
				if interval > 0 {
					nextAt = nextAt.Add(interval)
				}
			}
			perLat[wid] = lats
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	runtime.ReadMemStats(&m1)

	var merged []int64
	for _, s := range perLat {
		merged = append(merged, s...)
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i] < merged[j] })
	pctUS := func(p float64) float64 {
		if len(merged) == 0 {
			return 0
		}
		return float64(merged[int(float64(len(merged)-1)*p)]) / 1000.0
	}
	return scenarioResult{
		Name:      name,
		TargetQPS: targetQPS,
		ActualQPS: float64(total.Load()) / elapsed.Seconds(),
		Total:     total.Load(),
		Errors:    errs.Load(),
		P50US:     pctUS(0.50),
		P95US:     pctUS(0.95),
		P99US:     pctUS(0.99),
		P999US:    pctUS(0.999),
		GCCycles:  m1.NumGC - m0.NumGC,
		GCPauseMS: float64(m1.PauseTotalNs-m0.PauseTotalNs) / 1e6,
		HeapMB:    float64(m1.HeapAlloc) / (1 << 20),
	}
}

func generateDataset(n, dim int, seed int64) ([]vector.Record, [][]float64) {
	rng := rand.New(rand.NewSource(seed))
	recs := make([]vector.Record, n)
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		// Two clusters around -3 and +3 on axis 0 so online Split splits cleanly.
		bias := -3.0
		if i%2 == 1 {
			bias = 3.0
		}
		v[0] = bias + rng.NormFloat64()*0.5
		for d := 1; d < dim; d++ {
			v[d] = rng.NormFloat64()
		}
		recs[i] = vector.Record{
			ID:       fmt.Sprintf("v-%06d", i),
			Revision: 1,
			Vector:   v,
			Payload:  map[string]string{"rare": fmt.Sprint(i % 200), "group": fmt.Sprint(i % 10)},
		}
	}
	qCount := min(256, n)
	queries := make([][]float64, qCount)
	for i := range queries {
		queries[i] = recs[rng.Intn(n)].Vector
	}
	return recs, queries
}

func runEngineSuite(ctx context.Context, cfg benchConfig, recs []vector.Record, queries [][]float64) ([]scenarioResult, error) {
	tmpDir, err := os.MkdirTemp("", "vecdb-e2ebench-eng-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	idxCfg := vector.DefaultIndexConfig()
	idxCfg.ExactThreshold = 64
	idxCfg.Quantization = cfg.quant

	vsegRaw, err := vector.BuildSealedSegmentBytes(1, cfg.dim, idxCfg, recs)
	if err != nil {
		return nil, err
	}
	vsegPath := filepath.Join(tmpDir, "seg.vseg")
	if err := vector.WriteSealedSegmentFile(vsegPath, vsegRaw); err != nil {
		return nil, err
	}
	seg, err := vector.OpenSealedSegment(vsegPath, idxCfg)
	if err != nil {
		return nil, err
	}
	defer seg.Close()

	segPol := vector.SegmentPolicy{MaxGrowingNodes: cfg.records + 2000, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
	topoPol := vector.SplitMergePolicy{MaxShardNodes: cfg.records / 2, MergeMaxNodes: 1000, MinSplitBalance: 0.15, MaxConcurrentTasks: 2, DrainGracePeriod: 0}
	dyn, err := vector.NewDynamicShardedIndex(cfg.dim, idxCfg, segPol, topoPol, nil, nil, nil, "e2ebench/")
	if err != nil {
		return nil, err
	}
	defer dyn.Close()
	if err := dyn.Apply(recs); err != nil {
		return nil, err
	}
	if _, err := dyn.SplitShard(ctx, "index-0000"); err != nil {
		return nil, err
	}

	route := dyn.Routing()
	nearest := make([]vector.IndexPartitionID, len(queries))
	for i, qv := range queries {
		nearest[i] = route.QueryShards(qv)[0]
	}

	qLen := len(queries)
	rareFilter := map[string]string{"rare": "0"}
	var writeRev atomic.Uint64
	writeRev.Store(10)

	results := []scenarioResult{
		runPaced(fmt.Sprintf("engine: mmap SealedSegment (%s ef=%d)", cfg.quant, cfg.ef), cfg.qps, min(cfg.workers, 28), cfg.duration, func(w, s int) error {
			_, _, err := seg.Search(vector.Search{Vector: queries[(w*17+s)%qLen], K: 10, EFSearch: cfg.ef}, 64)
			return err
		}),
		runPaced(fmt.Sprintf("engine: Dynamic 2-Shard nprobe=1 (ef=%d)", cfg.ef), cfg.qps, min(cfg.workers, 28), cfg.duration, func(w, s int) error {
			idx := (w*17 + s) % qLen
			_, _, err := dyn.Search(vector.Search{Vector: queries[idx], K: 10, EFSearch: cfg.ef, IndexPartitions: []vector.IndexPartitionID{nearest[idx]}})
			return err
		}),
		runPaced(fmt.Sprintf("engine: Dynamic 2-Shard fanout=2 (ef=%d)", cfg.ef), cfg.qps, min(cfg.workers, 28), cfg.duration, func(w, s int) error {
			_, _, err := dyn.Search(vector.Search{Vector: queries[(w*17+s)%qLen], K: 10, EFSearch: cfg.ef})
			return err
		}),
		runPaced("engine: Filtered-Exact (rare=0)", cfg.qps, min(cfg.workers, 28), cfg.duration, func(w, s int) error {
			_, _, err := seg.Search(vector.Search{Vector: queries[(w*17+s)%qLen], K: 10, Filter: rareFilter}, 64)
			return err
		}),
		runPaced("engine: Mixed 98%R/2%W Dynamic 2-Shard", cfg.qps, min(cfg.workers, 28), cfg.duration, func(w, s int) error {
			idx := (w*17 + s) % qLen
			if s%50 == 0 {
				rev := writeRev.Add(1)
				return dyn.Apply([]vector.Record{{ID: fmt.Sprintf("hot-%d", (w*13+s)%200), Revision: rev, Vector: queries[idx]}})
			}
			_, _, err := dyn.Search(vector.Search{Vector: queries[idx], K: 10, EFSearch: cfg.ef, IndexPartitions: []vector.IndexPartitionID{nearest[idx]}})
			return err
		}),
	}
	return results, nil
}

type grpcBackend struct {
	rpcserver.Backend
	dim   int
	dyn   *vector.DynamicShardedIndex
	rev   atomic.Uint64
	route *vector.ClusterRouting
}

func (b *grpcBackend) VectorDimension() int { return b.dim }
func (b *grpcBackend) Layout() vector.PartitionLayout {
	return vector.PartitionLayout{Version: 2, Epoch: b.route.Version, DataPartitions: 1, Routing: b.route}
}
func (b *grpcBackend) SearchContext(_ context.Context, q vector.Search) ([]vector.Hit, error) {
	hits, _, err := b.dyn.Search(q)
	return hits, err
}
func (b *grpcBackend) Mutate(_ context.Context, id string, m vector.Mutation, del bool) (vector.Record, error) {
	rev := b.rev.Add(1)
	rec := vector.Record{ID: id, Revision: rev, Vector: m.Vector, Payload: m.Payload, Deleted: del}
	if err := b.dyn.Apply([]vector.Record{rec}); err != nil {
		return vector.Record{}, err
	}
	return rec, nil
}
func (b *grpcBackend) Get(_ context.Context, id string) (vector.Record, error) {
	return vector.Record{ID: id, Revision: 1, Vector: make([]float64, b.dim)}, nil
}

func runGRPCSuite(ctx context.Context, cfg benchConfig, recs []vector.Record, queries [][]float64) ([]scenarioResult, error) {
	const token = "e2ebench-grpc-secret-token"
	idxCfg := vector.DefaultIndexConfig()
	idxCfg.ExactThreshold = 64
	idxCfg.Quantization = cfg.quant
	segPol := vector.SegmentPolicy{MaxGrowingNodes: cfg.records + 2000, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
	topoPol := vector.SplitMergePolicy{MaxShardNodes: cfg.records / 2, MergeMaxNodes: 1000, MinSplitBalance: 0.15, MaxConcurrentTasks: 2, DrainGracePeriod: 0}

	dyn, err := vector.NewDynamicShardedIndex(cfg.dim, idxCfg, segPol, topoPol, nil, nil, nil, "e2ebench-grpc/")
	if err != nil {
		return nil, err
	}
	defer dyn.Close()
	if err := dyn.Apply(recs); err != nil {
		return nil, err
	}
	if _, err := dyn.SplitShard(ctx, "index-0000"); err != nil {
		return nil, err
	}

	route := dyn.Routing()
	b := &grpcBackend{dim: cfg.dim, dyn: dyn, route: route}
	b.rev.Store(10)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	srv := rpcserver.New(b, token, "e2ebench/grpc", true)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	numClients := max(1, cfg.clients)
	clients := make([]*sdk.Client, numClients)
	for i := 0; i < numClients; i++ {
		c, err := sdk.Dial(ctx, lis.Addr().String(), token, sdk.Options{Timeout: 5 * time.Second})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = clients[j].Close()
			}
			return nil, err
		}
		defer c.Close()
		clients[i] = c
	}

	qLen := len(queries)
	nearest := make([]string, qLen)
	for i, qv := range queries {
		nearest[i] = string(route.QueryShards(qv)[0])
	}
	rare := map[string]string{"rare": "0"}

	results := []scenarioResult{
		runPaced(fmt.Sprintf("grpc: Go SDK ANN nprobe=1 (ef=%d)", cfg.ef), cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
			idx := (w*17 + s) % qLen
			_, err := clients[w%numClients].Search(ctx, &pb.SearchRequest{
				Vector:          queries[idx],
				K:               10,
				EfSearch:        uint32(cfg.ef),
				IndexPartitions: []string{nearest[idx]},
			})
			return err
		}),
		runPaced(fmt.Sprintf("grpc: Go SDK ANN fanout=2 (ef=%d)", cfg.ef), cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
			idx := (w*17 + s) % qLen
			_, err := clients[w%numClients].Search(ctx, &pb.SearchRequest{
				Vector:   queries[idx],
				K:        10,
				EfSearch: uint32(cfg.ef),
			})
			return err
		}),
		runPaced("grpc: Go SDK Filtered-Exact (rare=0)", cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
			idx := (w*17 + s) % qLen
			_, err := clients[w%numClients].Search(ctx, &pb.SearchRequest{
				Vector:          queries[idx],
				K:               10,
				Filter:          rare,
				IndexPartitions: []string{nearest[idx]},
			})
			return err
		}),
		runPaced("grpc: Go SDK Mixed 98%R/2%W", cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
			idx := (w*17 + s) % qLen
			if s%50 == 0 {
				_, err := clients[w%numClients].Put(ctx, &pb.PutRequest{
					Id:        fmt.Sprintf("hot-%d", (w*13+s)%200),
					RequestId: fmt.Sprintf("req-%d-%d", w, s),
					Vector:    queries[idx],
				})
				return err
			}
			_, err := clients[w%numClients].Search(ctx, &pb.SearchRequest{
				Vector:          queries[idx],
				K:               10,
				EfSearch:        uint32(cfg.ef),
				IndexPartitions: []string{nearest[idx]},
			})
			return err
		}),
	}
	return results, nil
}

func runHTTPSuite(ctx context.Context, cfg benchConfig, recs []vector.Record, queries [][]float64) ([]scenarioResult, error) {
	mgr, err := vector.NewCollectionManager(nil, nil, nil)
	if err != nil {
		return nil, err
	}
	defer mgr.Close()

	numTenants := max(1, cfg.tenants)
	tenantIDs := make([]string, numTenants)
	tenantToks := make([]string, numTenants)
	idxCfg := vector.DefaultIndexConfig()
	idxCfg.ExactThreshold = 64
	idxCfg.Quantization = cfg.quant
	perTenant := max(20, cfg.records/numTenants)
	segPol := vector.SegmentPolicy{MaxGrowingNodes: perTenant + 2000, SealStaleRatio: 0.30, MaxSealedSegments: 4, CompactLiveRatio: 0.50}
	topoPol := vector.SplitMergePolicy{MaxShardNodes: perTenant / 2, MergeMaxNodes: 1000, MinSplitBalance: 0.15, MaxConcurrentTasks: 2, DrainGracePeriod: 0}

	for ti := 0; ti < numTenants; ti++ {
		tid := fmt.Sprintf("t%d", ti)
		tok := fmt.Sprintf("e2ebench-http-tok-%s", tid)
		tenantIDs[ti] = tid
		tenantToks[ti] = tok
		q := vector.DefaultTenantQuota()
		q.MaxReadQPS = 500000
		q.MaxWriteQPS = 200000
		q.MaxConcurrentQueries = 2048
		if _, err := mgr.CreateTenant(ctx, vector.Tenant{
			ID:      tid,
			Quota:   q,
			APIKeys: []vector.APIKeyRecord{{KeyID: "k1", TokenHash: vector.HashAPIToken(tok), Role: vector.RoleAdmin}},
		}); err != nil {
			return nil, err
		}
		if _, err := mgr.CreateCollection(ctx, tid, vector.CreateCollectionRequest{
			Name: "vecs", Dimension: cfg.dim, Config: &idxCfg, SegmentPolicy: &segPol, SplitMerge: &topoPol,
		}); err != nil {
			return nil, err
		}
		start := (ti * perTenant) % len(recs)
		for i := 0; i < perTenant; i++ {
			r := recs[(start+i)%len(recs)]
			if _, err := mgr.Mutate(ctx, tid, "vecs", fmt.Sprintf("v-%05d", i), vector.Mutation{
				RequestID: fmt.Sprintf("seed-%s-%05d", tid, i), Vector: r.Vector, Payload: r.Payload,
			}, false); err != nil {
				return nil, err
			}
		}
		if _, err := mgr.SplitShard(ctx, tid, "vecs", "index-0000"); err != nil {
			return nil, err
		}
	}

	// Minimal multi-tenant HTTP handler matching cmd/vector-server's REST surface.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := vector.ParseBearerToken(r.Header.Get("Authorization"))
		tid, role, ok := mgr.Authenticate(tok)
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/tenants/"), "/")
		if len(parts) < 4 || parts[0] != tid || parts[1] != "collections" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		col := parts[2]
		switch parts[3] {
		case "search":
			if !vector.RoleAllows(role, vector.RoleReader) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			var q vector.Search
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			hits, _, err := mgr.Search(r.Context(), tid, col, q)
			if err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"hits": hits})
		case "vectors":
			if len(parts) != 5 || !vector.RoleAllows(role, vector.RoleWriter) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			var mut vector.Mutation
			if err := json.NewDecoder(r.Body).Decode(&mut); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			rec, err := mgr.Mutate(r.Context(), tid, col, parts[4], mut, r.Method == http.MethodDelete)
			if err != nil {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(rec)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 512,
			MaxConnsPerHost:     512,
			IdleConnTimeout:     90 * time.Second,
		},
		Timeout: 10 * time.Second,
	}
	annBody, _ := json.Marshal(vector.Search{Vector: queries[0], K: 10, EFSearch: cfg.ef})

	results := []scenarioResult{
		runPaced(fmt.Sprintf("http: %d-Tenant ANN Search (ef=%d)", numTenants, cfg.ef), cfg.qps, max(cfg.workers, 64), cfg.duration, func(w, s int) error {
			ti := (w + s) % numTenants
			u := fmt.Sprintf("%s/v1/tenants/%s/collections/vecs/search", srv.URL, tenantIDs[ti])
			req, _ := http.NewRequest("POST", u, bytes.NewReader(annBody))
			req.Header.Set("Authorization", "Bearer "+tenantToks[ti])
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != 200 {
				return fmt.Errorf("http status %d", resp.StatusCode)
			}
			return nil
		}),
		runPaced(fmt.Sprintf("http: %d-Tenant Mixed 95%%R/5%%W", numTenants), cfg.qps, max(cfg.workers, 64), cfg.duration, func(w, s int) error {
			ti := (w + s) % numTenants
			if s%20 == 0 {
				body, _ := json.Marshal(vector.Mutation{RequestID: fmt.Sprintf("mw-%d-%d", w, s), Vector: queries[0]})
				u := fmt.Sprintf("%s/v1/tenants/%s/collections/vecs/vectors/hot-%d", srv.URL, tenantIDs[ti], (w*7+s)%100)
				req, _ := http.NewRequest("PUT", u, bytes.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+tenantToks[ti])
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				if err != nil {
					return err
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != 200 {
					return fmt.Errorf("put status %d", resp.StatusCode)
				}
				return nil
			}
			u := fmt.Sprintf("%s/v1/tenants/%s/collections/vecs/search", srv.URL, tenantIDs[ti])
			req, _ := http.NewRequest("POST", u, bytes.NewReader(annBody))
			req.Header.Set("Authorization", "Bearer "+tenantToks[ti])
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != 200 {
				return fmt.Errorf("search status %d", resp.StatusCode)
			}
			return nil
		}),
	}
	return results, nil
}

func runAll(ctx context.Context, cfg benchConfig) ([]scenarioResult, error) {
	if cfg.records < 20 || cfg.dim < 2 || cfg.dim > 4096 || cfg.ef < 1 {
		return nil, errors.New("invalid benchmark parameters")
	}
	recs, queries := generateDataset(cfg.records, cfg.dim, 40000)
	var all []scenarioResult
	switch cfg.mode {
	case "engine":
		return runEngineSuite(ctx, cfg, recs, queries)
	case "grpc":
		return runGRPCSuite(ctx, cfg, recs, queries)
	case "http":
		return runHTTPSuite(ctx, cfg, recs, queries)
	case "remote":
		return runRemoteSuite(ctx, cfg, recs, queries)
	case "all":
		r1, err := runEngineSuite(ctx, cfg, recs, queries)
		if err != nil {
			return nil, err
		}
		all = append(all, r1...)
		r2, err := runGRPCSuite(ctx, cfg, recs, queries)
		if err != nil {
			return nil, err
		}
		all = append(all, r2...)
		r3, err := runHTTPSuite(ctx, cfg, recs, queries)
		if err != nil {
			return nil, err
		}
		all = append(all, r3...)
		return all, nil
	default:
		return nil, fmt.Errorf("unknown mode %q (expected all, engine, grpc, http)", cfg.mode)
	}
}

func main() {
	var cfg benchConfig
	flag.StringVar(&cfg.mode, "mode", "all", "benchmark suite: all, engine, grpc, http, remote")
	flag.IntVar(&cfg.qps, "qps", 40000, "target QPS (0 = max burst)")
	flag.DurationVar(&cfg.duration, "duration", 5*time.Second, "duration per scenario")
	flag.IntVar(&cfg.records, "records", 10000, "number of vectors")
	flag.IntVar(&cfg.dim, "dim", 128, "vector dimension")
	flag.IntVar(&cfg.ef, "ef", 64, "HNSW ef_search")
	flag.IntVar(&cfg.workers, "workers", 64, "concurrent worker goroutines")
	flag.IntVar(&cfg.clients, "clients", 8, "gRPC SDK connection pool size")
	flag.IntVar(&cfg.tenants, "tenants", 4, "multi-tenant HTTP tenant count")
	flag.StringVar(&cfg.quant, "quant", vector.QuantF32, "quantization: f32, sq8, f64")
	flag.BoolVar(&cfg.asJSON, "json", false, "output JSON report")
	flag.StringVar(&cfg.grpcAddr, "grpc-addr", "", "remote mode: vector-server gRPC address")
	flag.StringVar(&cfg.httpAddr, "http-addr", "", "remote mode: vector-server HTTP address")
	flag.StringVar(&cfg.token, "token", "", "remote mode: API_TOKEN")
	flag.BoolVar(&cfg.verifyOnly, "verify-only", false, "remote mode: verify post-restart persisted marker")
	flag.IntVar(&cfg.writeWorkers, "write-workers", 256, "remote mode: concurrent writers for single-Put write benchmark")
	flag.IntVar(&cfg.writeBatchWorkers, "write-batch-workers", 24, "remote mode: concurrent workers for PutBatch write benchmark")
	flag.IntVar(&cfg.writeBatchSize, "write-batch-size", 128, "remote mode: batch size for PutBatch write benchmark")
	flag.BoolVar(&cfg.writeOnly, "write-only", false, "remote mode: run durable write-only benchmarks only")
	flag.Parse()

	ctx := context.Background()
	results, err := runAll(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2ebench failed: %v\n", err)
		os.Exit(1)
	}
	if cfg.asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(results)
		return
	}
	if len(results) == 0 {
		return
	}
	fmt.Printf("=== vecdb e2ebench (CPU=%d, records=%d, dim=%d, quant=%s, target=%d QPS, dur=%v) ===\n",
		runtime.NumCPU(), cfg.records, cfg.dim, cfg.quant, cfg.qps, cfg.duration)
	for _, r := range results {
		fmt.Println(r.String())
	}
}
