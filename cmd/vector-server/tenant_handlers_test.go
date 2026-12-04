package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/vector-storage/internal/vector"
)

func TestMultiTenantHTTPAPIRBACQuotaAndTopology(t *testing.T) {
	mgr, err := vector.NewCollectionManager(nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	legacyCalled := false
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		legacyCalled = true
		reply(w, 200, map[string]bool{"legacy": true})
	})
	const rootToken = "root-super-admin-token-0001"
	h := newMultiTenantHandler(base, mgr, rootToken)

	doReq := func(method, path, tok string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	// 1. Legacy path still passes straight through untouched.
	if w := doReq("GET", "/v1/cluster", rootToken, nil); w.Code != 200 || !legacyCalled {
		t.Fatalf("legacy route broken: code=%d called=%v", w.Code, legacyCalled)
	}

	// 2. Create two tenants with scoped RBAC keys (admin/writer/reader) and tight vector quota on alpha.
	const alphaAdmin = "alpha-admin-secret-token"
	const alphaWriter = "alpha-writer-secret-token"
	const alphaReader = "alpha-reader-secret-token"
	const betaAdmin = "beta-admin-secret-token"

	alphaQuota := vector.DefaultTenantQuota()
	alphaQuota.MaxVectors = 2
	w := doReq("POST", "/v1/tenants", rootToken, vector.Tenant{
		ID:    "alpha",
		Quota: alphaQuota,
		APIKeys: []vector.APIKeyRecord{
			{KeyID: "k-admin", TokenHash: vector.HashAPIToken(alphaAdmin), Role: vector.RoleAdmin},
			{KeyID: "k-writer", TokenHash: vector.HashAPIToken(alphaWriter), Role: vector.RoleWriter},
			{KeyID: "k-reader", TokenHash: vector.HashAPIToken(alphaReader), Role: vector.RoleReader},
		},
	})
	if w.Code != 201 {
		t.Fatalf("create tenant alpha failed: %d %s", w.Code, w.Body.String())
	}
	w = doReq("POST", "/v1/tenants", rootToken, vector.Tenant{
		ID: "beta",
		APIKeys: []vector.APIKeyRecord{
			{KeyID: "b-admin", TokenHash: vector.HashAPIToken(betaAdmin), Role: vector.RoleAdmin},
		},
	})
	if w.Code != 201 {
		t.Fatalf("create tenant beta failed: %d %s", w.Code, w.Body.String())
	}

	// 3. RBAC enforcement: writer/reader cannot create collection; beta cannot touch alpha.
	if w := doReq("POST", "/v1/tenants/alpha/collections", alphaWriter, vector.CreateCollectionRequest{Name: "docs", Dimension: 4}); w.Code != 403 {
		t.Fatalf("writer should be forbidden from creating collection: %d", w.Code)
	}
	if w := doReq("POST", "/v1/tenants/alpha/collections", betaAdmin, vector.CreateCollectionRequest{Name: "docs", Dimension: 4}); w.Code != 403 {
		t.Fatalf("cross-tenant admin must be forbidden: %d", w.Code)
	}
	if w := doReq("POST", "/v1/tenants/alpha/collections", alphaAdmin, vector.CreateCollectionRequest{
		Name: "docs", Dimension: 4, Config: &vector.IndexConfig{M: 8, EFConstruction: 32, EFSearch: 32, ExactThreshold: 8, MaxCandidates: 256, Metric: vector.MetricCosine, Quantization: vector.QuantF32},
	}); w.Code != 201 {
		t.Fatalf("alpha admin create collection failed: %d %s", w.Code, w.Body.String())
	}

	// 4. Reader blocked from PUT, allowed on GET/POST search.
	if w := doReq("PUT", "/v1/tenants/alpha/collections/docs/vectors/v1", alphaReader, vector.Mutation{RequestID: "r1", Vector: []float64{1, 0, 0, 0}}); w.Code != 403 {
		t.Fatalf("reader must be forbidden from PUT: %d", w.Code)
	}
	if w := doReq("PUT", "/v1/tenants/alpha/collections/docs/vectors/v1", alphaWriter, vector.Mutation{RequestID: "r1", Vector: []float64{1, 0, 0, 0}}); w.Code != 200 {
		t.Fatalf("writer PUT v1 failed: %d %s", w.Code, w.Body.String())
	}
	if w := doReq("PUT", "/v1/tenants/alpha/collections/docs/vectors/v2", alphaWriter, vector.Mutation{RequestID: "r2", Vector: []float64{0, 1, 0, 0}}); w.Code != 200 {
		t.Fatalf("writer PUT v2 failed: %d %s", w.Code, w.Body.String())
	}
	// Quota MaxVectors=2 exceeded on v3 -> 429 Too Many Requests!
	if w := doReq("PUT", "/v1/tenants/alpha/collections/docs/vectors/v3", alphaWriter, vector.Mutation{RequestID: "r3", Vector: []float64{0, 0, 1, 0}}); w.Code != 429 {
		t.Fatalf("expected 429 on MaxVectors quota exceeded, got %d %s", w.Code, w.Body.String())
	}
	// DELETE must bypass storage quota so tenant can reclaim space!
	if w := doReq("DELETE", "/v1/tenants/alpha/collections/docs/vectors/v1", alphaWriter, vector.Mutation{RequestID: "d1"}); w.Code != 200 {
		t.Fatalf("DELETE must bypass quota, got %d %s", w.Code, w.Body.String())
	}
	// Now v3 succeeds!
	if w := doReq("PUT", "/v1/tenants/alpha/collections/docs/vectors/v3", alphaWriter, vector.Mutation{RequestID: "r3b", Vector: []float64{0, 0, 1, 0}}); w.Code != 200 {
		t.Fatalf("v3 after delete failed: %d %s", w.Code, w.Body.String())
	}

	// 5. Reader can search and inspect stats.
	if w := doReq("POST", "/v1/tenants/alpha/collections/docs/search", alphaReader, vector.Search{Vector: []float64{0, 0, 1, 0}, K: 2}); w.Code != 200 {
		t.Fatalf("reader search failed: %d %s", w.Code, w.Body.String())
	}
	if w := doReq("GET", "/v1/tenants/alpha/collections/docs/stats", alphaReader, nil); w.Code != 200 {
		t.Fatalf("reader stats failed: %d %s", w.Code, w.Body.String())
	}
}

func TestMultiTenantHTTPTopologySplitMergeRebalanceAndRBAC(t *testing.T) {
	mgr, err := vector.NewCollectionManager(nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	const rootToken = "root-super-admin-token-0002"
	const adminTok = "topo-admin-secret-token"
	const writerTok = "topo-writer-secret-token"
	const readerTok = "topo-reader-secret-token"

	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) })
	h := newMultiTenantHandler(base, mgr, rootToken)

	doReq := func(method, path, tok string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	if w := doReq("POST", "/v1/tenants", rootToken, vector.Tenant{
		ID: "acme",
		APIKeys: []vector.APIKeyRecord{
			{KeyID: "a", TokenHash: vector.HashAPIToken(adminTok), Role: vector.RoleAdmin},
			{KeyID: "w", TokenHash: vector.HashAPIToken(writerTok), Role: vector.RoleWriter},
			{KeyID: "r", TokenHash: vector.HashAPIToken(readerTok), Role: vector.RoleReader},
		},
	}); w.Code != 201 {
		t.Fatalf("create tenant failed: %d %s", w.Code, w.Body.String())
	}

	smPol := vector.DefaultSplitMergePolicy()
	smPol.MaxShardNodes = 30
	smPol.MergeMaxNodes = 100
	smPol.DrainGracePeriod = 0
	if w := doReq("POST", "/v1/tenants/acme/collections", adminTok, vector.CreateCollectionRequest{
		Name:       "items",
		Dimension:  4,
		SplitMerge: &smPol,
	}); w.Code != 201 {
		t.Fatalf("create collection failed: %d %s", w.Code, w.Body.String())
	}

	// Insert 40 bimodal vectors via HTTP PUT.
	for i := 0; i < 40; i++ {
		x := -10.0
		if i%2 == 1 {
			x = 10.0
		}
		id := "item-" + string(rune('a'+(i/26))) + string(rune('a'+(i%26)))
		if w := doReq("PUT", "/v1/tenants/acme/collections/items/vectors/"+id, writerTok, vector.Mutation{
			RequestID: "req-" + id,
			Vector:    []float64{x + float64(i%5)*0.05, float64(i%3) * 0.1, 0, 0},
			Payload:   map[string]string{"side": string(rune('0' + (i % 2)))},
		}); w.Code != 200 {
			t.Fatalf("put %s failed: %d %s", id, w.Code, w.Body.String())
		}
	}

	// RBAC: writer and reader MUST be forbidden (403) from calling topology split/merge/rebalance!
	for _, tok := range []string{writerTok, readerTok} {
		if w := doReq("POST", "/v1/tenants/acme/collections/items/topology/split", tok, map[string]string{"shard_id": "index-0000"}); w.Code != 403 {
			t.Fatalf("non-admin allowed to split: %d", w.Code)
		}
		if w := doReq("POST", "/v1/tenants/acme/collections/items/topology/merge", tok, map[string]string{"shard_a": "index-0001", "shard_b": "index-0002"}); w.Code != 403 {
			t.Fatalf("non-admin allowed to merge: %d", w.Code)
		}
		if w := doReq("POST", "/v1/tenants/acme/collections/items/topology/rebalance", tok, nil); w.Code != 403 {
			t.Fatalf("non-admin allowed to rebalance: %d", w.Code)
		}
	}

	// 1. Admin triggers manual HTTP /topology/split (index-0000 -> index-0001, index-0002).
	w := doReq("POST", "/v1/tenants/acme/collections/items/topology/split", adminTok, map[string]string{"shard_id": "index-0000"})
	if w.Code != 200 {
		t.Fatalf("HTTP split failed: %d %s", w.Code, w.Body.String())
	}
	var splitTask vector.TopologyTask
	if err := json.Unmarshal(w.Body.Bytes(), &splitTask); err != nil || splitTask.Phase != vector.PhaseDone || len(splitTask.Targets) != 2 {
		t.Fatalf("unexpected HTTP split task: %+v err=%v", splitTask, err)
	}

	// Verify /stats shows 2 active shards & 40 live records, and /search finds both clusters.
	w = doReq("GET", "/v1/tenants/acme/collections/items/stats", readerTok, nil)
	if w.Code != 200 {
		t.Fatalf("stats failed: %d", w.Code)
	}
	var stats vector.CollectionStats
	if err := json.Unmarshal(w.Body.Bytes(), &stats); err != nil || stats.Live != 40 || len(stats.ShardLive) != 2 {
		t.Fatalf("unexpected post-split stats: %+v err=%v", stats, err)
	}
	w = doReq("POST", "/v1/tenants/acme/collections/items/search", readerTok, vector.Search{Vector: []float64{10, 0, 0, 0}, K: 5})
	if w.Code != 200 {
		t.Fatalf("post-split search failed: %d %s", w.Code, w.Body.String())
	}

	// 2. Admin triggers manual HTTP /topology/merge (2 -> 1).
	w = doReq("POST", "/v1/tenants/acme/collections/items/topology/merge", adminTok, map[string]any{
		"shard_a": splitTask.Targets[0],
		"shard_b": splitTask.Targets[1],
	})
	if w.Code != 200 {
		t.Fatalf("HTTP merge failed: %d %s", w.Code, w.Body.String())
	}
	var mergeTask vector.TopologyTask
	if err := json.Unmarshal(w.Body.Bytes(), &mergeTask); err != nil || mergeTask.Phase != vector.PhaseDone || len(mergeTask.Targets) != 1 {
		t.Fatalf("unexpected HTTP merge task: %+v err=%v", mergeTask, err)
	}

	// 3. Admin triggers HTTP /topology/rebalance (since 40 > MaxShardNodes=30, auto-splits again!).
	w = doReq("POST", "/v1/tenants/acme/collections/items/topology/rebalance", adminTok, nil)
	if w.Code != 200 {
		t.Fatalf("HTTP rebalance failed: %d %s", w.Code, w.Body.String())
	}
	var rebResp struct {
		Task *vector.TopologyTask `json:"task"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &rebResp); err != nil || rebResp.Task == nil || rebResp.Task.Kind != "split" || rebResp.Task.Phase != vector.PhaseDone {
		t.Fatalf("unexpected HTTP rebalance response: %s", w.Body.String())
	}
}
