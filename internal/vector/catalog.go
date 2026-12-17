package vector

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	tikverr "github.com/tikv/client-go/v2/error"
)

type Role string

const (
	RoleAdmin  Role = "admin"
	RoleWriter Role = "writer"
	RoleReader Role = "reader"

	CollectionCreating = "creating"
	CollectionActive   = "active"
	CollectionDropping = "dropping"
	CollectionDropped  = "dropped"
)

func validRole(r Role) bool {
	return r == RoleAdmin || r == RoleWriter || r == RoleReader
}

func RoleAllows(have, need Role) bool {
	switch have {
	case RoleAdmin:
		return true
	case RoleWriter:
		return need == RoleWriter || need == RoleReader
	case RoleReader:
		return need == RoleReader
	default:
		return false
	}
}

func HashAPIToken(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

type TenantQuota struct {
	MaxCollections       int     `json:"max_collections"`
	MaxVectors           int64   `json:"max_vectors"`
	MaxMemoryBytes       int64   `json:"max_memory_bytes"`
	MaxWriteQPS          float64 `json:"max_write_qps"`
	MaxReadQPS           float64 `json:"max_read_qps"`
	MaxConcurrentQueries int     `json:"max_concurrent_queries"`
}

func DefaultTenantQuota() TenantQuota {
	return TenantQuota{
		MaxCollections:       32,
		MaxVectors:           10_000_000,
		MaxMemoryBytes:       8 << 30, // 8 GiB
		MaxWriteQPS:          5000,
		MaxReadQPS:           10000,
		MaxConcurrentQueries: 256,
	}
}

type APIKeyRecord struct {
	KeyID     string `json:"key_id"`
	TokenHash string `json:"token_hash"`
	Role      Role   `json:"role"`
	Disabled  bool   `json:"disabled,omitempty"`
}

type Tenant struct {
	ID        string         `json:"id"`
	Quota     TenantQuota    `json:"quota"`
	APIKeys   []APIKeyRecord `json:"api_keys"`
	CreatedMS int64          `json:"created_ms"`
}

type Collection struct {
	TenantID        string           `json:"tenant_id"`
	Name            string           `json:"name"`
	CollectionID    string           `json:"collection_id"`
	NamespacePrefix string           `json:"namespace_prefix"`
	Dimension       int              `json:"dimension"`
	Config          IndexConfig      `json:"config"`
	SegmentPolicy   SegmentPolicy    `json:"segment_policy"`
	SplitMerge      SplitMergePolicy `json:"split_merge_policy"`
	InitialShards   int              `json:"initial_shards"`
	DataPartitions  int              `json:"data_partitions"`
	State           string           `json:"state"`
	CreatedMS       int64            `json:"created_ms"`
}

type CreateCollectionRequest struct {
	Name           string            `json:"name"`
	Dimension      int               `json:"dimension"`
	Config         *IndexConfig      `json:"config,omitempty"`
	SegmentPolicy  *SegmentPolicy    `json:"segment_policy,omitempty"`
	SplitMerge     *SplitMergePolicy `json:"split_merge_policy,omitempty"`
	InitialShards  int               `json:"initial_shards,omitempty"`
	DataPartitions int               `json:"data_partitions,omitempty"`
}

func validCatalogName(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

// Catalog persists multi-tenant and collection metadata (optionally backed by
// TiKV via *Repository; falls back to in-memory when repo == nil).
type Catalog struct {
	mu          sync.RWMutex
	repo        *Repository
	tenants     map[string]Tenant
	collections map[string]map[string]Collection // tenantID -> name -> Collection
}

func NewCatalog(repo *Repository) *Catalog {
	return &Catalog{
		repo:        repo,
		tenants:     map[string]Tenant{},
		collections: map[string]map[string]Collection{},
	}
}

func (c *Catalog) tenantKey(id string) []byte {
	return []byte(c.repo.Prefix + "catalog/tenants/" + id)
}

func (c *Catalog) collectionKey(tenantID, name string) []byte {
	return []byte(c.repo.Prefix + "catalog/collections/" + tenantID + "/" + name)
}

func cloneTenant(t Tenant) Tenant {
	t.APIKeys = append([]APIKeyRecord(nil), t.APIKeys...)
	return t
}

// Load hydrates the in-memory catalog cache from TiKV if repo != nil.
func (c *Catalog) Load(ctx context.Context) error {
	if c.repo == nil {
		return nil
	}
	tx, err := c.repo.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	tenants := map[string]Tenant{}
	it, err := tx.Iter([]byte(c.repo.Prefix+"catalog/tenants/"), []byte(c.repo.Prefix+"catalog/tenants0"))
	if err != nil {
		return err
	}
	for it.Valid() {
		var t Tenant
		if err := json.Unmarshal(it.Value(), &t); err != nil {
			it.Close()
			return err
		}
		tenants[t.ID] = t
		if err := it.Next(); err != nil {
			it.Close()
			return err
		}
	}
	it.Close()

	collections := map[string]map[string]Collection{}
	it2, err := tx.Iter([]byte(c.repo.Prefix+"catalog/collections/"), []byte(c.repo.Prefix+"catalog/collections0"))
	if err != nil {
		return err
	}
	for it2.Valid() {
		var col Collection
		if err := json.Unmarshal(it2.Value(), &col); err != nil {
			it2.Close()
			return err
		}
		if col.State != CollectionDropped {
			if collections[col.TenantID] == nil {
				collections[col.TenantID] = map[string]Collection{}
			}
			collections[col.TenantID][col.Name] = col
		}
		if err := it2.Next(); err != nil {
			it2.Close()
			return err
		}
	}
	it2.Close()

	c.mu.Lock()
	c.tenants = tenants
	c.collections = collections
	c.mu.Unlock()
	return nil
}

func (c *Catalog) CreateTenant(ctx context.Context, t Tenant) (Tenant, error) {
	if !validCatalogName(t.ID) {
		return Tenant{}, errors.New("invalid tenant id")
	}
	if t.Quota == (TenantQuota{}) {
		t.Quota = DefaultTenantQuota()
	}
	for _, k := range t.APIKeys {
		if k.KeyID == "" || len(k.TokenHash) != 64 || !validRole(k.Role) {
			return Tenant{}, errors.New("invalid api key record")
		}
	}
	t.CreatedMS = time.Now().UnixMilli()

	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.tenants[t.ID]; exists {
		return Tenant{}, ErrConflict
	}
	if c.repo != nil {
		tx, err := c.repo.begin()
		if err != nil {
			return Tenant{}, err
		}
		defer tx.Rollback()
		if _, err := tx.Get(ctx, c.tenantKey(t.ID)); err == nil {
			return Tenant{}, ErrConflict
		} else if !tikverr.IsErrNotFound(err) {
			return Tenant{}, err
		}
		if err := putJSON(tx, c.tenantKey(t.ID), t); err != nil {
			return Tenant{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return Tenant{}, err
		}
	}
	c.tenants[t.ID] = cloneTenant(t)
	return cloneTenant(t), nil
}

func (c *Catalog) GetTenant(id string) (Tenant, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tenants[id]
	if !ok {
		return Tenant{}, false
	}
	return cloneTenant(t), true
}

func (c *Catalog) ListTenants() []Tenant {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Tenant, 0, len(c.tenants))
	for _, t := range c.tenants {
		out = append(out, cloneTenant(t))
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}

func (c *Catalog) DeleteTenant(ctx context.Context, id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.tenants[id]; !ok {
		return ErrNotFound
	}
	if len(c.collections[id]) > 0 {
		return errors.New("cannot delete tenant with active collections")
	}
	if c.repo != nil {
		tx, err := c.repo.begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := tx.Delete(c.tenantKey(id)); err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	delete(c.tenants, id)
	delete(c.collections, id)
	return nil
}

// Authenticate verifies a raw bearer token in constant time across all enabled
// tenant API keys, returning (tenantID, role, true) on match.
func (c *Catalog) Authenticate(rawToken string) (string, Role, bool) {
	if rawToken == "" {
		return "", "", false
	}
	gotHash := []byte(HashAPIToken(rawToken))
	c.mu.RLock()
	defer c.mu.RUnlock()
	var matchedTenant string
	var matchedRole Role
	matched := false
	for _, t := range c.tenants {
		for _, k := range t.APIKeys {
			if k.Disabled {
				continue
			}
			if subtle.ConstantTimeCompare(gotHash, []byte(k.TokenHash)) == 1 {
				matchedTenant = t.ID
				matchedRole = k.Role
				matched = true
			}
		}
	}
	return matchedTenant, matchedRole, matched
}

func (c *Catalog) CreateCollection(ctx context.Context, tenantID string, req CreateCollectionRequest) (Collection, error) {
	if !validCatalogName(tenantID) || !validCatalogName(req.Name) {
		return Collection{}, errors.New("invalid tenant or collection name")
	}
	if req.Dimension < 1 || req.Dimension > 4096 {
		return Collection{}, errors.New("invalid collection dimension")
	}
	cfg := DefaultIndexConfig()
	if req.Config != nil {
		cfg = *req.Config
	}
	if err := cfg.validate(); err != nil {
		return Collection{}, err
	}
	segPol := DefaultSegmentPolicy()
	if req.SegmentPolicy != nil {
		segPol = *req.SegmentPolicy
	}
	smPol := DefaultSplitMergePolicy()
	if req.SplitMerge != nil {
		smPol = *req.SplitMerge
	}
	shards := req.InitialShards
	if shards <= 0 {
		shards = 1
	}
	if shards > MaxDynamicShards {
		return Collection{}, fmt.Errorf("initial_shards must be 1..%d", MaxDynamicShards)
	}
	dataParts := req.DataPartitions
	if dataParts <= 0 {
		dataParts = 1
	}
	if dataParts > 64 {
		return Collection{}, errors.New("data_partitions must be 1..64")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	tenant, ok := c.tenants[tenantID]
	if !ok {
		return Collection{}, ErrNotFound
	}
	if tenant.Quota.MaxCollections > 0 && len(c.collections[tenantID]) >= tenant.Quota.MaxCollections {
		return Collection{}, ErrQuotaExceeded
	}
	if _, exists := c.collections[tenantID][req.Name]; exists {
		return Collection{}, ErrConflict
	}

	cid := uuid.NewString()
	col := Collection{
		TenantID:        tenantID,
		Name:            req.Name,
		CollectionID:    cid,
		NamespacePrefix: fmt.Sprintf("tenants/%s/%s/", tenantID, cid),
		Dimension:       req.Dimension,
		Config:          cfg,
		SegmentPolicy:   segPol,
		SplitMerge:      smPol,
		InitialShards:   shards,
		DataPartitions:  dataParts,
		State:           CollectionActive,
		CreatedMS:       time.Now().UnixMilli(),
	}
	if c.repo != nil {
		tx, err := c.repo.begin()
		if err != nil {
			return Collection{}, err
		}
		defer tx.Rollback()
		// Name uniqueness must be checked in storage, not just this process's cache.
		if _, err := tx.Get(ctx, c.tenantKey(tenantID)); err != nil {
			return Collection{}, err
		}
		if _, err := tx.Get(ctx, c.collectionKey(tenantID, req.Name)); err == nil {
			return Collection{}, ErrConflict
		} else if !tikverr.IsErrNotFound(err) {
			return Collection{}, err
		}
		if err := putJSON(tx, c.collectionKey(tenantID, req.Name), col); err != nil {
			return Collection{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return Collection{}, err
		}
	}
	if c.collections[tenantID] == nil {
		c.collections[tenantID] = map[string]Collection{}
	}
	c.collections[tenantID][req.Name] = col
	return col, nil
}

func (c *Catalog) GetCollection(tenantID, name string) (Collection, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	col, ok := c.collections[tenantID][name]
	return col, ok
}

func (c *Catalog) ListCollections(tenantID string) []Collection {
	c.mu.RLock()
	defer c.mu.RUnlock()
	cols := c.collections[tenantID]
	out := make([]Collection, 0, len(cols))
	for _, col := range cols {
		out = append(out, col)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Name < out[b].Name })
	return out
}

func (c *Catalog) DropCollection(ctx context.Context, tenantID, name string) (Collection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	col, ok := c.collections[tenantID][name]
	if !ok {
		return Collection{}, ErrNotFound
	}
	col.State = CollectionDropped
	if c.repo != nil {
		tx, err := c.repo.begin()
		if err != nil {
			return Collection{}, err
		}
		defer tx.Rollback()
		// Persist cleanup independently of the public name so recreating that name
		// cannot hide an older collection's unfinished GC.
		current, err := tx.Get(ctx, c.collectionKey(tenantID, name))
		if err != nil {
			return Collection{}, err
		}
		var stored Collection
		if err = json.Unmarshal(current, &stored); err != nil {
			return Collection{}, err
		}
		if stored.CollectionID != col.CollectionID {
			return Collection{}, ErrConflict
		}
		if err := putJSON(tx, []byte(c.repo.Prefix+"catalog/gc/"+col.CollectionID), col); err != nil {
			return Collection{}, err
		}
		if err := tx.Delete(c.collectionKey(tenantID, name)); err != nil {
			return Collection{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return Collection{}, err
		}
	}
	delete(c.collections[tenantID], name)
	return col, nil
}

type RotateAPIKeyResult struct {
	TenantID     string `json:"tenant_id"`
	KeyID        string `json:"key_id"`
	Secret       string `json:"secret"`
	Role         Role   `json:"role"`
	RevokedKeyID string `json:"revoked_key_id,omitempty"`
}

// RotateAPIKey issues a new random API key for the tenant and optionally
// disables an existing key atomically in the catalog (and backing repository).
func (c *Catalog) RotateAPIKey(ctx context.Context, tenantID, oldKeyID string, roleOverride Role) (RotateAPIKeyResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.tenants[tenantID]
	if !ok {
		return RotateAPIKeyResult{}, ErrNotFound
	}
	updated := cloneTenant(t)
	role := roleOverride
	revoked := ""
	if oldKeyID != "" {
		found := false
		for idx := range updated.APIKeys {
			if updated.APIKeys[idx].KeyID == oldKeyID {
				updated.APIKeys[idx].Disabled = true
				found = true
				revoked = oldKeyID
				if role == "" {
					role = updated.APIKeys[idx].Role
				}
				break
			}
		}
		if !found {
			return RotateAPIKeyResult{}, ErrNotFound
		}
	}
	if role == "" {
		role = RoleWriter
	}
	if !validRole(role) {
		return RotateAPIKeyResult{}, errors.New("invalid role")
	}
	rawBytes := make([]byte, 32)
	if _, err := rand.Read(rawBytes); err != nil {
		return RotateAPIKeyResult{}, err
	}
	secret := "vdb_" + hex.EncodeToString(rawBytes)
	keyID := "key-" + uuid.NewString()[:8]
	updated.APIKeys = append(updated.APIKeys, APIKeyRecord{
		KeyID:     keyID,
		TokenHash: HashAPIToken(secret),
		Role:      role,
	})
	if c.repo != nil {
		tx, err := c.repo.begin()
		if err != nil {
			return RotateAPIKeyResult{}, err
		}
		defer tx.Rollback()
		if err := putJSON(tx, c.tenantKey(tenantID), updated); err != nil {
			return RotateAPIKeyResult{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return RotateAPIKeyResult{}, err
		}
	}
	c.tenants[tenantID] = updated
	return RotateAPIKeyResult{
		TenantID:     tenantID,
		KeyID:        keyID,
		Secret:       secret,
		Role:         role,
		RevokedKeyID: revoked,
	}, nil
}

func ParseBearerToken(header string) string {
	if !strings.HasPrefix(header, "Bearer ") {
		return ""
	}
	return strings.TrimSpace(strings.TrimPrefix(header, "Bearer "))
}
