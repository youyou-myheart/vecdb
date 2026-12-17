package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/vector-storage/internal/blobstate"
	"example.com/vector-storage/internal/vector"
)

type stubOpsService struct {
	statuses []vector.PartitionStatus
	failErr  error
}

func (s *stubOpsService) Get(context.Context, string) (vector.Record, error) {
	return vector.Record{}, vector.ErrNotFound
}
func (s *stubOpsService) Mutate(context.Context, string, vector.Mutation, bool) (vector.Record, error) {
	return vector.Record{}, nil
}

func (s *stubOpsService) Sync(context.Context) error                 { return nil }
func (s *stubOpsService) Search(vector.Search) ([]vector.Hit, error) { return nil, nil }
func (s *stubOpsService) Checkpoint(context.Context) (vector.Manifest, error) {
	return vector.Manifest{}, nil
}
func (s *stubOpsService) Rebuild(context.Context) error { return nil }
func (s *stubOpsService) PartitionStatuses(context.Context) ([]vector.PartitionStatus, error) {
	return s.statuses, s.failErr
}
func (s *stubOpsService) SyncPartition(_ context.Context, pid vector.DataPartitionID) error {
	if pid == 99 {
		return vector.ErrNotFound
	}
	return s.failErr
}
func (s *stubOpsService) CheckpointPartition(_ context.Context, pid vector.DataPartitionID) (vector.Manifest, error) {
	if pid == 99 {
		return vector.Manifest{}, vector.ErrNotFound
	}
	return vector.Manifest{Generation: "gen-1"}, s.failErr
}
func (s *stubOpsService) RebuildPartition(_ context.Context, pid vector.DataPartitionID) error {
	if pid == 99 {
		return vector.ErrNotFound
	}
	return s.failErr
}
func (s *stubOpsService) BlobStateStats() []blobstate.DomainStats {
	return []blobstate.DomainStats{{Domain: "p0"}}
}
func (s *stubOpsService) MutationGroupStats() []vector.MutationGroupStats {
	return []vector.MutationGroupStats{{Partition: "0", MaxRecords: 64, Running: true}}
}

func TestAdminControlPlaneAndFStoreProxyEndpoints(t *testing.T) {
	// Mock FMaster admin HTTP endpoint
	fmaster := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fstore-tok" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"bad fstore token"}`))
			return
		}
		if r.URL.Path == "/v1/ops/probe" && r.Header.Get("X-Force-Fail") == "1" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"probe boom"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"path":"` + r.URL.Path + `"}`))
	}))
	defer fmaster.Close()

	svc := &stubOpsService{
		statuses: []vector.PartitionStatus{
			{DataPartition: 0, IndexPartition: "index-0000", WALHead: 10, HNSWCursor: 10, LiveRecords: 5, Dimension: 4},
		},
	}
	rc := vector.NewRuntimeController(vector.RuntimeConfig{DefaultEFSearch: 32}, nil)
	audit, err := vector.NewAuditLogger(128, "")
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	defer audit.Close()

	h := newHandlerWithAdmin(svc, svc, 4, "admin-tok", "unit/ns", &adminControlConfig{
		Namespace:        "unit/ns",
		StorageBackend:   "fstore",
		Runtime:          rc,
		Audit:            audit,
		FStoreMasterHTTP: fmaster.URL,
		FStoreAdminToken: "fstore-tok",
		StartedAt:        time.Now().Add(-10 * time.Second),
	})

	call := func(method, path string, body any) *httptest.ResponseRecorder {
		var rdr *bytes.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		} else {
			rdr = bytes.NewReader(nil)
		}
		req := httptest.NewRequest(method, path, rdr)
		req.Header.Set("Authorization", "Bearer admin-tok")
		req.Header.Set("X-Admin-Actor", "ops-tester")
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Overview & Partitions
	if rec := call(http.MethodGet, "/v1/admin/overview", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"storage_backend":"fstore"`) {
		t.Fatalf("overview failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodGet, "/v1/admin/partitions", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"index-0000"`) {
		t.Fatalf("partitions failed: %d %s", rec.Code, rec.Body.String())
	}

	// Per-partition sync, checkpoint, rebuild + 404 + 400
	for _, action := range []string{"sync", "checkpoint", "rebuild"} {
		if rec := call(http.MethodPost, "/v1/admin/partitions/0/"+action, map[string]any{}); rec.Code != http.StatusOK {
			t.Fatalf("partition %s failed: %d %s", action, rec.Code, rec.Body.String())
		}
		if rec := call(http.MethodPost, "/v1/admin/partitions/99/"+action, map[string]any{}); rec.Code != http.StatusNotFound {
			t.Fatalf("partition %s unknown expected 404, got %d", action, rec.Code)
		}
	}
	if rec := call(http.MethodPost, "/v1/admin/partitions/0/drop", map[string]any{}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid partition action, got %d", rec.Code)
	}
	if rec := call(http.MethodPost, "/v1/admin/partitions/abc/sync", map[string]any{}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-int partition id, got %d", rec.Code)
	}

	// Config GET/PATCH/invalid + ReadOnly
	if rec := call(http.MethodGet, "/v1/admin/config", nil); rec.Code != http.StatusOK {
		t.Fatalf("config get: %d", rec.Code)
	}
	ef := 128
	if rec := call(http.MethodPatch, "/v1/admin/config", map[string]any{"default_ef_search": ef}); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"default_ef_search":128`) {
		t.Fatalf("config patch: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodPatch, "/v1/admin/config", map[string]any{"default_ef_search": 99999}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for out-of-range ef_search, got %d", rec.Code)
	}
	if rec := call(http.MethodPost, "/v1/admin/readonly", map[string]any{"enabled": true, "reason": "test-ro"}); rec.Code != http.StatusOK || !rc.ReadOnly() {
		t.Fatalf("readonly post: %d %s", rec.Code, rec.Body.String())
	}

	// FStore proxy routes (status + all 5 POST ops)
	if rec := call(http.MethodGet, "/v1/admin/fstore/status", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/v1/status") {
		t.Fatalf("fstore status proxy: %d %s", rec.Code, rec.Body.String())
	}
	fstoreOps := []struct {
		route string
		body  map[string]any
	}{
		{"/v1/admin/fstore/server/state", map[string]any{"server_id": "s0", "disabled": true}},
		{"/v1/admin/fstore/server/traffic", map[string]any{"server_id": "s0", "bytes_per_second": 1024}},
		{"/v1/admin/fstore/fmeta/drain", map[string]any{"node_id": "m0", "draining": true}},
		{"/v1/admin/fstore/recovery/pause", map[string]any{"paused": true}},
		{"/v1/admin/fstore/probe", map[string]any{"server_id": "s0"}},
	}
	for _, op := range fstoreOps {
		if rec := call(http.MethodPost, op.route, op.body); rec.Code != http.StatusOK {
			t.Fatalf("fstore proxy %s failed: %d %s", op.route, rec.Code, rec.Body.String())
		}
	}

	// Audit log query + limit validation
	if rec := call(http.MethodGet, "/v1/admin/audit?limit=50&action=fstore_probe", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"actor":"ops-tester"`) {
		t.Fatalf("audit query failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodGet, "/v1/admin/audit?limit=5000", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid audit limit, got %d", rec.Code)
	}

	// Unconfigured FStore admin returns 503 cleanly
	hNoFStore := newHandlerWithAdmin(svc, svc, 4, "admin-tok", "unit/no-fstore", &adminControlConfig{
		Namespace: "unit/no-fstore",
		Runtime:   rc,
		Audit:     audit,
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/admin/fstore/status", nil)
	req.Header.Set("Authorization", "Bearer admin-tok")
	rec := httptest.NewRecorder()
	hNoFStore.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when FSTORE_MASTER_ADMIN unset, got %d", rec.Code)
	}
}
