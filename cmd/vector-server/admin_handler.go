package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"time"

	"example.com/vector-storage/internal/blobstate"
	"example.com/vector-storage/internal/vector"
)

type adminControlConfig struct {
	Namespace        string
	StorageBackend   string
	Runtime          *vector.RuntimeController
	Audit            *vector.AuditLogger
	FStoreMasterHTTP string
	FStoreAdminToken string
	StartedAt        time.Time
}

type partitionOpsAPI interface {
	PartitionStatuses(context.Context) ([]vector.PartitionStatus, error)
	SyncPartition(context.Context, vector.DataPartitionID) error
	CheckpointPartition(context.Context, vector.DataPartitionID) (vector.Manifest, error)
	RebuildPartition(context.Context, vector.DataPartitionID) error
	BlobStateStats() []blobstate.DomainStats
	MutationGroupStats() []vector.MutationGroupStats
}

func requestActor(r *http.Request) string {
	if a := strings.TrimSpace(r.Header.Get("X-Admin-Actor")); a != "" {
		return a
	}
	return r.RemoteAddr
}

func registerAdminHandlers(mux *http.ServeMux, service searchAPI, cfg adminControlConfig) {
	fstoreClient := &http.Client{Timeout: 10 * time.Second}
	callFStore := func(ctx context.Context, method, path string, payload []byte) (int, []byte, error) {
		base := strings.TrimRight(strings.TrimSpace(cfg.FStoreMasterHTTP), "/")
		if base == "" {
			return 0, nil, errors.New("FSTORE_MASTER_ADMIN is not configured")
		}
		if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
			base = "http://" + base
		}
		req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(payload))
		if err != nil {
			return 0, nil, err
		}
		if cfg.FStoreAdminToken != "" {
			req.Header.Set("Authorization", "Bearer "+cfg.FStoreAdminToken)
		}
		if len(payload) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := fstoreClient.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		return resp.StatusCode, raw, err
	}

	// Token-protected Go pprof diagnostics (auth enforced by outer handler wrapper).
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	// Unified vecdb + FStore operational overview.
	mux.HandleFunc("/v1/admin/overview", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		resp := map[string]any{
			"status":          "ok",
			"namespace":       cfg.Namespace,
			"storage_backend": cfg.StorageBackend,
			"uptime_seconds":  time.Since(cfg.StartedAt).Seconds(),
			"runtime_config":  cfg.Runtime.Snapshot(),
		}
		if ops, ok := service.(partitionOpsAPI); ok {
			parts, err := ops.PartitionStatuses(r.Context())
			if err != nil {
				resp["partitions_error"] = err.Error()
			} else {
				var totalLive int
				var totalLag uint64
				var maxLag uint64
				for _, pt := range parts {
					totalLive += pt.LiveRecords
					totalLag += pt.WALLag
					if pt.WALLag > maxLag {
						maxLag = pt.WALLag
					}
				}
				resp["partitions_summary"] = map[string]any{
					"count":        len(parts),
					"live_records": totalLive,
					"total_lag":    totalLag,
					"max_lag":      maxLag,
				}
				resp["partitions"] = parts
			}
			if domains := ops.BlobStateStats(); len(domains) > 0 {
				resp["blobstate_domains"] = domains
			}
			if groups := ops.MutationGroupStats(); len(groups) > 0 {
				resp["mutation_groups"] = groups
			}
		}
		if cfg.FStoreMasterHTTP != "" {
			code, raw, err := callFStore(r.Context(), http.MethodGet, "/v1/status", nil)
			if err != nil {
				resp["fstore_error"] = err.Error()
			} else if code != http.StatusOK {
				resp["fstore_error"] = fmt.Sprintf("fmaster admin HTTP %d: %s", code, strings.TrimSpace(string(raw)))
			} else {
				var fs any
				if json.Unmarshal(raw, &fs) == nil {
					resp["fstore"] = fs
				}
			}
		}
		reply(w, http.StatusOK, resp)
	})

	// Per-partition WAL/HNSW lag & index stats.
	mux.HandleFunc("/v1/admin/partitions", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ops, ok := service.(partitionOpsAPI)
		if !ok {
			reply(w, http.StatusNotImplemented, map[string]string{"error": "partition ops unavailable"})
			return
		}
		parts, err := ops.PartitionStatuses(r.Context())
		if err != nil {
			reply(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		reply(w, http.StatusOK, map[string]any{
			"partitions":        parts,
			"blobstate_domains": ops.BlobStateStats(),
			"mutation_groups":   ops.MutationGroupStats(),
		})
	})

	// Targeted per-partition ops: POST /v1/admin/partitions/{id}/{sync|checkpoint|rebuild}
	mux.HandleFunc("/v1/admin/partitions/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ops, ok := service.(partitionOpsAPI)
		if !ok {
			reply(w, http.StatusNotImplemented, map[string]string{"error": "partition ops unavailable"})
			return
		}
		tail := strings.TrimPrefix(r.URL.Path, "/v1/admin/partitions/")
		parts := strings.Split(tail, "/")
		if len(parts) != 2 {
			reply(w, http.StatusBadRequest, map[string]string{"error": "expected /v1/admin/partitions/{id}/{sync|checkpoint|rebuild}"})
			return
		}
		pidNum, err := strconv.Atoi(parts[0])
		if err != nil || pidNum < 0 {
			reply(w, http.StatusBadRequest, map[string]string{"error": "invalid partition id"})
			return
		}
		pid := vector.DataPartitionID(pidNum)
		action := parts[1]
		actor := requestActor(r)
		target := fmt.Sprintf("partition/%d", pidNum)

		switch action {
		case "sync":
			err = ops.SyncPartition(r.Context(), pid)
			cfg.Audit.Record(actor, "partition_sync", target, nil, err)
			if err != nil {
				status := http.StatusServiceUnavailable
				if errors.Is(err, vector.ErrNotFound) {
					status = http.StatusNotFound
				}
				reply(w, status, map[string]string{"error": err.Error()})
				return
			}
			reply(w, http.StatusOK, map[string]any{"ok": true, "partition": pidNum, "action": "sync"})
		case "checkpoint":
			m, err := ops.CheckpointPartition(r.Context(), pid)
			cfg.Audit.Record(actor, "partition_checkpoint", target, nil, err)
			if err != nil {
				status := http.StatusServiceUnavailable
				if errors.Is(err, vector.ErrNotFound) {
					status = http.StatusNotFound
				}
				reply(w, status, map[string]string{"error": err.Error()})
				return
			}
			reply(w, http.StatusOK, map[string]any{"ok": true, "partition": pidNum, "manifest": m})
		case "rebuild":
			err = ops.RebuildPartition(r.Context(), pid)
			cfg.Audit.Record(actor, "partition_rebuild", target, nil, err)
			if err != nil {
				status := http.StatusServiceUnavailable
				if errors.Is(err, vector.ErrNotFound) {
					status = http.StatusNotFound
				}
				reply(w, status, map[string]string{"error": err.Error()})
				return
			}
			reply(w, http.StatusOK, map[string]any{"ok": true, "partition": pidNum, "action": "rebuild"})
		default:
			reply(w, http.StatusBadRequest, map[string]string{"error": "unsupported partition action; expected sync, checkpoint, or rebuild"})
		}
	})

	// Runtime hot-config inspection and updates.
	mux.HandleFunc("/v1/admin/config", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			reply(w, http.StatusOK, cfg.Runtime.Snapshot())
		case http.MethodPatch, http.MethodPost:
			if cfg.Runtime == nil {
				reply(w, http.StatusNotImplemented, map[string]string{"error": "runtime config unavailable"})
				return
			}
			var patch vector.RuntimeConfigUpdate
			if err := decode(w, r, &patch); err != nil {
				reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			updated, err := cfg.Runtime.Update(patch)
			cfg.Audit.Record(requestActor(r), "runtime_config_update", cfg.Namespace, map[string]any{"patch": patch, "result": updated}, err)
			if err != nil {
				reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			reply(w, http.StatusOK, updated)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	// One-click read-only maintenance mode switch.
	mux.HandleFunc("/v1/admin/readonly", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if cfg.Runtime == nil {
			reply(w, http.StatusNotImplemented, map[string]string{"error": "runtime config unavailable"})
			return
		}
		var req struct {
			Enabled bool   `json:"enabled"`
			Reason  string `json:"reason,omitempty"`
		}
		if err := decode(w, r, &req); err != nil {
			reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		snap := cfg.Runtime.SetReadOnly(req.Enabled, req.Reason)
		cfg.Audit.Record(requestActor(r), "set_read_only", cfg.Namespace, map[string]any{"enabled": req.Enabled, "reason": req.Reason}, nil)
		reply(w, http.StatusOK, snap)
	})

	// Structured audit log query.
	mux.HandleFunc("/v1/admin/audit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		limit := 100
		if raw := r.URL.Query().Get("limit"); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil || v < 1 || v > 1000 {
				reply(w, http.StatusBadRequest, map[string]string{"error": "limit must be 1..1000"})
				return
			}
			limit = v
		}
		action := strings.TrimSpace(r.URL.Query().Get("action"))
		entries := cfg.Audit.Query(limit, action)
		reply(w, http.StatusOK, map[string]any{"entries": entries, "count": len(entries)})
	})

	// Unified FStore control-plane proxy endpoints with vecdb-side auth and audit trail.
	mux.HandleFunc("/v1/admin/fstore/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		code, raw, err := callFStore(r.Context(), http.MethodGet, "/v1/status", nil)
		if err != nil {
			reply(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write(raw)
	})

	proxyFStoreOp := func(routePath, fstorePath, auditAction string) {
		mux.HandleFunc(routePath, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
			if err != nil {
				reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			var parsed map[string]any
			_ = json.Unmarshal(body, &parsed)
			code, raw, callErr := callFStore(r.Context(), http.MethodPost, fstorePath, body)
			var auditErr error
			if callErr != nil {
				auditErr = callErr
			} else if code < 200 || code >= 300 {
				auditErr = fmt.Errorf("fmaster HTTP %d: %s", code, strings.TrimSpace(string(raw)))
			}
			cfg.Audit.Record(requestActor(r), auditAction, "fstore", parsed, auditErr)
			if callErr != nil {
				reply(w, http.StatusServiceUnavailable, map[string]string{"error": callErr.Error()})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_, _ = w.Write(raw)
		})
	}
	proxyFStoreOp("/v1/admin/fstore/server/state", "/v1/ops/server/state", "fstore_server_state")
	proxyFStoreOp("/v1/admin/fstore/server/traffic", "/v1/ops/server/traffic", "fstore_server_traffic")
	proxyFStoreOp("/v1/admin/fstore/fmeta/drain", "/v1/ops/fmeta/drain", "fstore_fmeta_drain")
	proxyFStoreOp("/v1/admin/fstore/recovery/pause", "/v1/ops/recovery/pause", "fstore_recovery_pause")
	proxyFStoreOp("/v1/admin/fstore/probe", "/v1/ops/probe", "fstore_probe")
}
