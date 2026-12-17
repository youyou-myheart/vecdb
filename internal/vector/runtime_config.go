package vector

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// ErrReadOnly is returned for write operations while read-only maintenance mode is active.
var ErrReadOnly = errors.New("server is in read-only maintenance mode")

// RuntimeConfig holds hot-reloadable server control-plane parameters.
type RuntimeConfig struct {
	ReadOnly             bool   `json:"read_only"`
	ReadOnlyReason       string `json:"read_only_reason,omitempty"`
	DefaultEFSearch      int    `json:"default_ef_search"`
	SlowQueryMS          int64  `json:"slow_query_ms"`
	SlowWriteMS          int64  `json:"slow_write_ms"`
	MutationGroupRecords int    `json:"mutation_group_records"`
	MutationGroupBytes   int    `json:"mutation_group_bytes"`
	SyncIntervalMS       int64  `json:"sync_interval_ms"`
}

// RuntimeConfigUpdate represents a partial PATCH update to RuntimeConfig.
type RuntimeConfigUpdate struct {
	ReadOnly             *bool   `json:"read_only,omitempty"`
	ReadOnlyReason       *string `json:"read_only_reason,omitempty"`
	DefaultEFSearch      *int    `json:"default_ef_search,omitempty"`
	SlowQueryMS          *int64  `json:"slow_query_ms,omitempty"`
	SlowWriteMS          *int64  `json:"slow_write_ms,omitempty"`
	MutationGroupRecords *int    `json:"mutation_group_records,omitempty"`
	MutationGroupBytes   *int    `json:"mutation_group_bytes,omitempty"`
	SyncIntervalMS       *int64  `json:"sync_interval_ms,omitempty"`
}

// RuntimeController manages lock-free hot-path reads and validated runtime updates.
type RuntimeController struct {
	mu                   sync.RWMutex
	cfg                  RuntimeConfig
	readOnly             atomic.Bool
	defaultEFSearch      atomic.Int64
	slowQueryMS          atomic.Int64
	slowWriteMS          atomic.Int64
	syncIntervalMS       atomic.Int64
	onGroupLimitsChanged func(maxRecords, maxBytes int)
}

func NewRuntimeController(initial RuntimeConfig, onGroupLimitsChanged func(maxRecords, maxBytes int)) *RuntimeController {
	if initial.MutationGroupRecords <= 0 {
		initial.MutationGroupRecords = mutationGroupRecords
	}
	if initial.MutationGroupBytes <= 0 {
		initial.MutationGroupBytes = mutationGroupBytes
	}
	if initial.SyncIntervalMS <= 0 {
		initial.SyncIntervalMS = 500
	}
	c := &RuntimeController{
		cfg:                  initial,
		onGroupLimitsChanged: onGroupLimitsChanged,
	}
	c.readOnly.Store(initial.ReadOnly)
	c.defaultEFSearch.Store(int64(initial.DefaultEFSearch))
	c.slowQueryMS.Store(initial.SlowQueryMS)
	c.slowWriteMS.Store(initial.SlowWriteMS)
	c.syncIntervalMS.Store(initial.SyncIntervalMS)
	return c
}

func (c *RuntimeController) Snapshot() RuntimeConfig {
	if c == nil {
		return RuntimeConfig{
			MutationGroupRecords: mutationGroupRecords,
			MutationGroupBytes:   mutationGroupBytes,
			SyncIntervalMS:       500,
		}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cfg
}

func (c *RuntimeController) CheckWritable() error {
	if c != nil && c.readOnly.Load() {
		return ErrReadOnly
	}
	return nil
}

func (c *RuntimeController) ReadOnly() bool {
	return c != nil && c.readOnly.Load()
}

func (c *RuntimeController) DefaultEFSearch() int {
	if c == nil {
		return 0
	}
	return int(c.defaultEFSearch.Load())
}

func (c *RuntimeController) SlowQueryMS() int64 {
	if c == nil {
		return 0
	}
	return c.slowQueryMS.Load()
}

func (c *RuntimeController) SlowWriteMS() int64 {
	if c == nil {
		return 0
	}
	return c.slowWriteMS.Load()
}

func (c *RuntimeController) SyncIntervalMS() int64 {
	if c == nil {
		return 500
	}
	v := c.syncIntervalMS.Load()
	if v <= 0 {
		return 500
	}
	return v
}

func (c *RuntimeController) SetReadOnly(enabled bool, reason string) RuntimeConfig {
	c.mu.Lock()
	c.cfg.ReadOnly = enabled
	if enabled {
		c.cfg.ReadOnlyReason = reason
	} else {
		c.cfg.ReadOnlyReason = ""
	}
	c.readOnly.Store(enabled)
	snap := c.cfg
	c.mu.Unlock()
	return snap
}

func (c *RuntimeController) Update(u RuntimeConfigUpdate) (RuntimeConfig, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := c.cfg
	if u.ReadOnly != nil {
		next.ReadOnly = *u.ReadOnly
		if !next.ReadOnly {
			next.ReadOnlyReason = ""
		}
	}
	if u.ReadOnlyReason != nil {
		next.ReadOnlyReason = *u.ReadOnlyReason
	}
	if u.DefaultEFSearch != nil {
		if *u.DefaultEFSearch < 0 || *u.DefaultEFSearch > 4096 {
			return RuntimeConfig{}, errors.New("default_ef_search must be 0..4096")
		}
		next.DefaultEFSearch = *u.DefaultEFSearch
	}
	if u.SlowQueryMS != nil {
		if *u.SlowQueryMS < 0 || *u.SlowQueryMS > 600000 {
			return RuntimeConfig{}, errors.New("slow_query_ms must be 0..600000")
		}
		next.SlowQueryMS = *u.SlowQueryMS
	}
	if u.SlowWriteMS != nil {
		if *u.SlowWriteMS < 0 || *u.SlowWriteMS > 600000 {
			return RuntimeConfig{}, errors.New("slow_write_ms must be 0..600000")
		}
		next.SlowWriteMS = *u.SlowWriteMS
	}
	groupChanged := false
	if u.MutationGroupRecords != nil {
		if *u.MutationGroupRecords < 1 || *u.MutationGroupRecords > maxMutationGroupRecords {
			return RuntimeConfig{}, fmt.Errorf("mutation_group_records must be 1..%d", maxMutationGroupRecords)
		}
		next.MutationGroupRecords = *u.MutationGroupRecords
		groupChanged = true
	}
	if u.MutationGroupBytes != nil {
		if *u.MutationGroupBytes < 65536 || *u.MutationGroupBytes > maxMutationGroupBytes {
			return RuntimeConfig{}, fmt.Errorf("mutation_group_bytes must be 65536..%d", maxMutationGroupBytes)
		}
		next.MutationGroupBytes = *u.MutationGroupBytes
		groupChanged = true
	}
	if u.SyncIntervalMS != nil {
		if *u.SyncIntervalMS < 50 || *u.SyncIntervalMS > 60000 {
			return RuntimeConfig{}, errors.New("sync_interval_ms must be 50..60000")
		}
		next.SyncIntervalMS = *u.SyncIntervalMS
	}

	c.cfg = next
	c.readOnly.Store(next.ReadOnly)
	c.defaultEFSearch.Store(int64(next.DefaultEFSearch))
	c.slowQueryMS.Store(next.SlowQueryMS)
	c.slowWriteMS.Store(next.SlowWriteMS)
	c.syncIntervalMS.Store(next.SyncIntervalMS)
	if groupChanged && c.onGroupLimitsChanged != nil {
		c.onGroupLimitsChanged(next.MutationGroupRecords, next.MutationGroupBytes)
	}
	return next, nil
}
