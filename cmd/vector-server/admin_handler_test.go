package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/vector-storage/internal/vector"
)

func TestAdminControlPlaneEndpoints(t *testing.T) {
	// Mock FStore master admin HTTP server.
	fstoreHits := 0
	mockFStore := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fstore-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		fstoreHits++
		switch r.URL.Path {
		case "/v1/status":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"role":"fmaster","writable":true,"summary":{"servers_online":5}}`))
		case "/v1/ops/server/state":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true,"server_id":"s0","disabled":true,"revision":42}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mockFStore.Close()

	ctrl := vector.NewRuntimeController(vector.RuntimeConfig{SyncIntervalMS: 500}, nil)
	audit, err := vector.NewAuditLogger(100, "")
	if err != nil {
		t.Fatal(err)
	}
	defer audit.Close()

	f := backend()
	h := newHandlerWithAdmin(f, f, 2, testToken, "unit-ns", &adminControlConfig{
		Namespace:        "unit-ns",
		StorageBackend:   "fstore",
		Runtime:          ctrl,
		Audit:            audit,
		FStoreMasterHTTP: mockFStore.URL,
		FStoreAdminToken: "fstore-secret",
		StartedAt:        time.Now(),
	})

	// Unauthorized requests rejected (including pprof and admin).
	if w := request(h, "GET", "/v1/admin/overview", "", false); w.Code != 401 {
		t.Fatalf("expected 401 on overview, got %d", w.Code)
	}
	if w := request(h, "GET", "/debug/pprof/", "", false); w.Code != 401 {
		t.Fatalf("expected 401 on pprof, got %d", w.Code)
	}

	// Authorized overview returns vecdb + fstore status.
	w := request(h, "GET", "/v1/admin/overview", "", true)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"servers_online":5`) {
		t.Fatalf("overview unexpected: code=%d body=%s", w.Code, w.Body.String())
	}

	// Hot-update runtime config via PATCH.
	w = request(h, "PATCH", "/v1/admin/config", `{"default_ef_search":128,"slow_query_ms":15}`, true)
	if w.Code != 200 || ctrl.DefaultEFSearch() != 128 || ctrl.SlowQueryMS() != 15 {
		t.Fatalf("config patch failed: code=%d body=%s", w.Code, w.Body.String())
	}

	// Toggle read-only mode.
	w = request(h, "POST", "/v1/admin/readonly", `{"enabled":true,"reason":"upgrade"}`, true)
	if w.Code != 200 || !ctrl.ReadOnly() {
		t.Fatalf("readonly enable failed: code=%d body=%s", w.Code, w.Body.String())
	}

	// Proxy FStore server drain op and verify audit entry recorded.
	w = request(h, "POST", "/v1/admin/fstore/server/state", `{"server_id":"s0","disabled":true}`, true)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"revision":42`) {
		t.Fatalf("fstore proxy failed: code=%d body=%s", w.Code, w.Body.String())
	}
	if fstoreHits < 2 {
		t.Fatalf("expected >=2 fstore admin calls, got %d", fstoreHits)
	}

	// Audit log contains config update, readonly toggle, and fstore op.
	w = request(h, "GET", "/v1/admin/audit?limit=10", "", true)
	if w.Code != 200 {
		t.Fatalf("audit query failed: code=%d", w.Code)
	}
	var auditResp struct {
		Count   int                 `json:"count"`
		Entries []vector.AuditEntry `json:"entries"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &auditResp); err != nil || auditResp.Count != 3 {
		t.Fatalf("expected 3 audit entries, got %+v err=%v", auditResp, err)
	}
}
