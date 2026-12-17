package vector

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRuntimeControllerHotUpdatesAndValidation(t *testing.T) {
	var gotRec, gotBytes int
	ctrl := NewRuntimeController(RuntimeConfig{}, func(r, b int) {
		gotRec, gotBytes = r, b
	})
	if ctrl.ReadOnly() || ctrl.CheckWritable() != nil {
		t.Fatal("expected writable by default")
	}

	// Toggle read-only mode.
	snap := ctrl.SetReadOnly(true, "planned maintenance")
	if !snap.ReadOnly || snap.ReadOnlyReason != "planned maintenance" {
		t.Fatalf("unexpected readonly snapshot: %+v", snap)
	}
	if !errors.Is(ctrl.CheckWritable(), ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly, got %v", ctrl.CheckWritable())
	}

	// Partial hot update via Update().
	ef := 96
	sq := int64(25)
	gr := 256
	gb := 4 << 20
	si := int64(200)
	ro := false
	updated, err := ctrl.Update(RuntimeConfigUpdate{
		ReadOnly:             &ro,
		DefaultEFSearch:      &ef,
		SlowQueryMS:          &sq,
		MutationGroupRecords: &gr,
		MutationGroupBytes:   &gb,
		SyncIntervalMS:       &si,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.ReadOnly || updated.ReadOnlyReason != "" || updated.DefaultEFSearch != 96 || updated.SlowQueryMS != 25 || updated.SyncIntervalMS != 200 {
		t.Fatalf("unexpected updated config: %+v", updated)
	}
	if gotRec != 256 || gotBytes != 4<<20 {
		t.Fatalf("expected group callback (256, 4MiB), got (%d, %d)", gotRec, gotBytes)
	}

	// Invalid bounds rejected without mutating state.
	badEF := 9999
	if _, err := ctrl.Update(RuntimeConfigUpdate{DefaultEFSearch: &badEF}); err == nil {
		t.Fatal("expected invalid default_ef_search error")
	}
	if ctrl.DefaultEFSearch() != 96 {
		t.Fatal("failed update mutated state")
	}
}

func TestAuditLoggerRingBufferAndFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	al, err := NewAuditLogger(3, path)
	if err != nil {
		t.Fatal(err)
	}
	defer al.Close()

	al.Record("ops1", "a1", "t1", map[string]any{"k": 1}, nil)
	al.Record("ops1", "a2", "t2", nil, errors.New("boom"))
	al.Record("ops2", "a1", "t3", nil, nil)
	al.Record("ops2", "a3", "t4", nil, nil)

	// Ring buffer kept newest 3 entries (newest first).
	got := al.Query(10, "")
	if len(got) != 3 || got[0].Action != "a3" || got[1].Action != "a1" || got[2].Action != "a2" || got[2].OK {
		t.Fatalf("unexpected audit ring entries: %+v", got)
	}
	filtered := al.Query(10, "a1")
	if len(filtered) != 1 || filtered[0].Target != "t3" {
		t.Fatalf("unexpected filtered audit entries: %+v", filtered)
	}

	// JSONL file persisted all 4 lines.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 audit lines in file, got %d", len(lines))
	}
}
