package main

import (
	"context"
	"testing"
	"time"

	"example.com/vector-storage/internal/vector"
)

func TestE2EBenchSmokeAllModes(t *testing.T) {
	cfg := benchConfig{
		mode:     "all",
		qps:      2000,
		duration: 150 * time.Millisecond,
		records:  200,
		dim:      16,
		ef:       32,
		workers:  4,
		clients:  2,
		tenants:  2,
		quant:    vector.QuantF32,
	}
	results, err := runAll(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runAll failed: %v", err)
	}
	if len(results) != 11 {
		t.Fatalf("expected 11 scenarios across engine+grpc+http, got %d", len(results))
	}
	for _, r := range results {
		if r.Total == 0 || r.Errors != 0 {
			t.Fatalf("scenario %s failed: total=%d errs=%d", r.Name, r.Total, r.Errors)
		}
	}
}
