package main

import (
	"strings"
	"testing"
)

func TestOpsConsoleEndpoint(t *testing.T) {
	f := backend()
	h := newHandler(f, f, 2, testToken, "unit-ns")

	// /ui HTML shell loads without Authorization header so browsers can prompt for token.
	w := request(h, "GET", "/ui", "", false)
	if w.Code != 200 || !strings.Contains(w.Header().Get("Content-Type"), "text/html") || !strings.Contains(w.Body.String(), "vecdb + FStore Ops Console") {
		t.Fatalf("unexpected /ui response: code=%d ct=%q", w.Code, w.Header().Get("Content-Type"))
	}
	// API endpoints remain strictly authenticated.
	if w2 := request(h, "GET", "/healthz", "", false); w2.Code != 401 {
		t.Fatalf("expected 401 on /healthz without auth, got %d", w2.Code)
	}
}
