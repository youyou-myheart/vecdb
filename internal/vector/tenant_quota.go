package vector

import (
	"errors"
	"math"
	"sync"
	"time"
)

var (
	ErrUnauthorized  = errors.New("unauthorized")
	ErrForbidden     = errors.New("forbidden")
	ErrRateLimited   = errors.New("tenant rate limit exceeded")
	ErrQuotaExceeded = errors.New("tenant quota exceeded")
)

type tokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newTokenBucket(qps float64) *tokenBucket {
	if qps <= 0 {
		return nil
	}
	burst := math.Max(1, math.Ceil(qps))
	return &tokenBucket{
		rate:   qps,
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

func (b *tokenBucket) allow(now time.Time) bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = math.Min(b.burst, b.tokens+elapsed*b.rate)
		b.last = now
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

type tenantLimitState struct {
	quota      TenantQuota
	writeQPS   *tokenBucket
	readQPS    *tokenBucket
	querySlots chan struct{}
}

// TenantLimiter enforces per-tenant write/read QPS token buckets, concurrent
// query semaphores, and live vector / memory byte quotas to prevent noisy
// neighbors from starving shared cluster resources.
type TenantLimiter struct {
	mu      sync.Mutex
	tenants map[string]*tenantLimitState
}

func NewTenantLimiter() *TenantLimiter {
	return &TenantLimiter{tenants: map[string]*tenantLimitState{}}
}

func (l *TenantLimiter) Configure(tenantID string, q TenantQuota) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var slots chan struct{}
	if q.MaxConcurrentQueries > 0 {
		slots = make(chan struct{}, q.MaxConcurrentQueries)
	}
	l.tenants[tenantID] = &tenantLimitState{
		quota:      q,
		writeQPS:   newTokenBucket(q.MaxWriteQPS),
		readQPS:    newTokenBucket(q.MaxReadQPS),
		querySlots: slots,
	}
}

func (l *TenantLimiter) Remove(tenantID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.tenants, tenantID)
}

func (l *TenantLimiter) state(tenantID string) *tenantLimitState {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tenants[tenantID]
}

func (l *TenantLimiter) AllowWrite(tenantID string) error {
	st := l.state(tenantID)
	if st == nil {
		return nil
	}
	if !st.writeQPS.allow(time.Now()) {
		return ErrRateLimited
	}
	return nil
}

// CheckStorageQuota verifies vector count and estimated memory bytes before an
// upsert. Deletes bypass storage quotas so tenants can always reclaim space.
func (l *TenantLimiter) CheckStorageQuota(tenantID string, currentVectors, currentBytes, addVectors, addBytes int64, isDelete bool) error {
	if isDelete {
		return nil
	}
	st := l.state(tenantID)
	if st == nil {
		return nil
	}
	if st.quota.MaxVectors > 0 && currentVectors+addVectors > st.quota.MaxVectors {
		return ErrQuotaExceeded
	}
	if st.quota.MaxMemoryBytes > 0 && currentBytes+addBytes > st.quota.MaxMemoryBytes {
		return ErrQuotaExceeded
	}
	return nil
}

// AcquireRead checks the tenant's read QPS bucket and acquires one concurrent
// query slot, returning a release function that must be deferred by the caller.
func (l *TenantLimiter) AcquireRead(tenantID string) (func(), error) {
	st := l.state(tenantID)
	if st == nil {
		return func() {}, nil
	}
	if !st.readQPS.allow(time.Now()) {
		return nil, ErrRateLimited
	}
	if st.querySlots == nil {
		return func() {}, nil
	}
	select {
	case st.querySlots <- struct{}{}:
		return func() { <-st.querySlots }, nil
	default:
		return nil, ErrRateLimited
	}
}
