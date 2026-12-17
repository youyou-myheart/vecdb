package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"time"

	"example.com/vector-storage/internal/vector"
)

func tenantErrorStatus(err error) int {
	switch {
	case errors.Is(err, vector.ErrUnauthorized):
		return http.StatusUnauthorized
	case errors.Is(err, vector.ErrForbidden):
		return http.StatusForbidden
	case errors.Is(err, vector.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, vector.ErrConflict):
		return http.StatusConflict
	case errors.Is(err, vector.ErrRateLimited), errors.Is(err, vector.ErrQuotaExceeded):
		return http.StatusTooManyRequests
	case errors.Is(err, vector.ErrNotVisible):
		return http.StatusServiceUnavailable
	default:
		return http.StatusBadRequest
	}
}

// newMultiTenantHandler layers multi-tenant/multi-collection REST endpoints
// (/v1/tenants/...) alongside the existing single-collection handler so legacy
// zero-config routes (/v1/vectors/*, /v1/search, /v1/cluster) remain 100% compatible.
func newMultiTenantHandler(base http.Handler, mgr *vector.CollectionManager, rootToken string) http.Handler {
	if mgr == nil {
		return base
	}
	rootBytes := []byte(rootToken)

	authorize := func(r *http.Request, targetTenant string, needRole vector.Role) (bool, int, string) {
		bearer := vector.ParseBearerToken(r.Header.Get("Authorization"))
		if bearer == "" {
			return false, http.StatusUnauthorized, "unauthorized"
		}
		if len(rootBytes) > 0 && subtle.ConstantTimeCompare([]byte(bearer), rootBytes) == 1 {
			return true, 0, ""
		}
		tenantID, role, ok := mgr.Authenticate(bearer)
		if !ok {
			return false, http.StatusUnauthorized, "unauthorized"
		}
		if targetTenant == "" || tenantID != targetTenant {
			return false, http.StatusForbidden, "forbidden"
		}
		if !vector.RoleAllows(role, needRole) {
			return false, http.StatusForbidden, "insufficient role"
		}
		return true, 0, ""
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/tenants" && !strings.HasPrefix(r.URL.Path, "/v1/tenants/") {
			base.ServeHTTP(w, r)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		r = r.WithContext(ctx)

		// /v1/tenants
		if r.URL.Path == "/v1/tenants" {
			if ok, code, msg := authorize(r, "", vector.RoleAdmin); !ok {
				reply(w, code, map[string]string{"error": msg})
				return
			}
			switch r.Method {
			case http.MethodGet:
				reply(w, http.StatusOK, map[string]any{"tenants": mgr.Catalog().ListTenants()})
			case http.MethodPost:
				var req vector.Tenant
				if err := decode(w, r, &req); err != nil {
					reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
				created, err := mgr.CreateTenant(ctx, req)
				if err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusCreated, created)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
			return
		}

		// Parse /v1/tenants/{tenant}[/...]
		rest := strings.TrimPrefix(r.URL.Path, "/v1/tenants/")
		parts := strings.Split(rest, "/")
		tenantID := parts[0]
		if tenantID == "" {
			reply(w, http.StatusBadRequest, map[string]string{"error": "missing tenant id"})
			return
		}

		// /v1/tenants/{tenant}
		if len(parts) == 1 {
			switch r.Method {
			case http.MethodGet:
				if ok, code, msg := authorize(r, tenantID, vector.RoleReader); !ok {
					reply(w, code, map[string]string{"error": msg})
					return
				}
				t, ok := mgr.Catalog().GetTenant(tenantID)
				if !ok {
					reply(w, http.StatusNotFound, map[string]string{"error": "tenant not found"})
					return
				}
				reply(w, http.StatusOK, t)
			case http.MethodDelete:
				if ok, code, msg := authorize(r, "", vector.RoleAdmin); !ok {
					reply(w, code, map[string]string{"error": msg})
					return
				}
				if err := mgr.DeleteTenant(ctx, tenantID); err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusOK, map[string]bool{"deleted": true})
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
			return
		}

		// /v1/tenants/{tenant}/keys/rotate
		if len(parts) == 3 && parts[1] == "keys" && parts[2] == "rotate" {
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			if ok, code, msg := authorize(r, tenantID, vector.RoleAdmin); !ok {
				reply(w, code, map[string]string{"error": msg})
				return
			}
			var req struct {
				OldKeyID string      `json:"old_key_id"`
				Role     vector.Role `json:"role,omitempty"`
			}
			if err := decode(w, r, &req); err != nil {
				reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			res, err := mgr.RotateAPIKey(ctx, tenantID, req.OldKeyID, req.Role)
			if err != nil {
				reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
				return
			}
			reply(w, http.StatusOK, res)
			return
		}

		if parts[1] != "collections" {
			reply(w, http.StatusNotFound, map[string]string{"error": "unknown tenant endpoint"})
			return
		}

		// /v1/tenants/{tenant}/collections
		if len(parts) == 2 {
			switch r.Method {
			case http.MethodGet:
				if ok, code, msg := authorize(r, tenantID, vector.RoleReader); !ok {
					reply(w, code, map[string]string{"error": msg})
					return
				}
				reply(w, http.StatusOK, map[string]any{"collections": mgr.Catalog().ListCollections(tenantID)})
			case http.MethodPost:
				if ok, code, msg := authorize(r, tenantID, vector.RoleAdmin); !ok {
					reply(w, code, map[string]string{"error": msg})
					return
				}
				var req vector.CreateCollectionRequest
				if err := decode(w, r, &req); err != nil {
					reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
				col, err := mgr.CreateCollection(ctx, tenantID, req)
				if err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusCreated, col)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
			return
		}

		colName := parts[2]
		// /v1/tenants/{tenant}/collections/{col}
		if len(parts) == 3 {
			switch r.Method {
			case http.MethodGet:
				if ok, code, msg := authorize(r, tenantID, vector.RoleReader); !ok {
					reply(w, code, map[string]string{"error": msg})
					return
				}
				col, ok := mgr.Catalog().GetCollection(tenantID, colName)
				if !ok {
					reply(w, http.StatusNotFound, map[string]string{"error": "collection not found"})
					return
				}
				reply(w, http.StatusOK, col)
			case http.MethodDelete:
				if ok, code, msg := authorize(r, tenantID, vector.RoleAdmin); !ok {
					reply(w, code, map[string]string{"error": msg})
					return
				}
				dropped, err := mgr.DropCollection(ctx, tenantID, colName)
				if err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusOK, dropped)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
			return
		}

		// Collection sub-resources
		switch parts[3] {
		case "vectors":
			if len(parts) != 5 || parts[4] == "" {
				reply(w, http.StatusBadRequest, map[string]string{"error": "missing vector id"})
				return
			}
			vecID := parts[4]
			switch r.Method {
			case http.MethodGet:
				if ok, code, msg := authorize(r, tenantID, vector.RoleReader); !ok {
					reply(w, code, map[string]string{"error": msg})
					return
				}
				rec, err := mgr.Get(tenantID, colName, vecID)
				if err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusOK, rec)
			case http.MethodPut, http.MethodDelete:
				if ok, code, msg := authorize(r, tenantID, vector.RoleWriter); !ok {
					reply(w, code, map[string]string{"error": msg})
					return
				}
				var mut vector.Mutation
				if err := decode(w, r, &mut); err != nil {
					reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
				rec, err := mgr.Mutate(ctx, tenantID, colName, vecID, mut, r.Method == http.MethodDelete)
				if err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusOK, rec)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}

		case "search":
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			if ok, code, msg := authorize(r, tenantID, vector.RoleReader); !ok {
				reply(w, code, map[string]string{"error": msg})
				return
			}
			var q vector.Search
			if err := decode(w, r, &q); err != nil {
				reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			hits, stats, err := mgr.Search(ctx, tenantID, colName, q)
			if err != nil {
				reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
				return
			}
			reply(w, http.StatusOK, map[string]any{"hits": hits, "stats": stats, "partial": false})

		case "checkpoint":
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			if ok, code, msg := authorize(r, tenantID, vector.RoleAdmin); !ok {
				reply(w, code, map[string]string{"error": msg})
				return
			}
			cp, err := mgr.Checkpoint(ctx, tenantID, colName)
			if err != nil {
				reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
				return
			}
			reply(w, http.StatusOK, cp)

		case "stats":
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			if ok, code, msg := authorize(r, tenantID, vector.RoleReader); !ok {
				reply(w, code, map[string]string{"error": msg})
				return
			}
			st, err := mgr.Stats(tenantID, colName)
			if err != nil {
				reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
				return
			}
			reply(w, http.StatusOK, st)

		case "topology":
			if len(parts) != 5 || r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			if ok, code, msg := authorize(r, tenantID, vector.RoleAdmin); !ok {
				reply(w, code, map[string]string{"error": msg})
				return
			}
			switch parts[4] {
			case "split":
				var req struct {
					ShardID vector.IndexPartitionID `json:"shard_id"`
				}
				if err := decode(w, r, &req); err != nil {
					reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
				task, err := mgr.SplitShard(ctx, tenantID, colName, req.ShardID)
				if err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusOK, task)
			case "merge":
				var req struct {
					ShardA vector.IndexPartitionID `json:"shard_a"`
					ShardB vector.IndexPartitionID `json:"shard_b"`
				}
				if err := decode(w, r, &req); err != nil {
					reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
					return
				}
				task, err := mgr.MergeShards(ctx, tenantID, colName, req.ShardA, req.ShardB)
				if err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusOK, task)
			case "rebalance":
				task, err := mgr.AutoRebalance(ctx, tenantID, colName)
				if err != nil {
					reply(w, tenantErrorStatus(err), map[string]string{"error": err.Error()})
					return
				}
				reply(w, http.StatusOK, map[string]any{"task": task})
			default:
				reply(w, http.StatusNotFound, map[string]string{"error": "unknown topology operation"})
			}

		default:
			reply(w, http.StatusNotFound, map[string]string{"error": "unknown collection endpoint"})
		}
	})
}
