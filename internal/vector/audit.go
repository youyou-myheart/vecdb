package vector

import (
	"encoding/json"
	"log/slog"
	"os"
	"sync"
	"time"
)

// AuditEntry records a single control-plane or operational action.
type AuditEntry struct {
	TimestampMS int64          `json:"ts_ms"`
	Actor       string         `json:"actor"`
	Action      string         `json:"action"`
	Target      string         `json:"target"`
	Detail      map[string]any `json:"detail,omitempty"`
	OK          bool           `json:"ok"`
	Error       string         `json:"error,omitempty"`
}

// AuditLogger persists structured audit entries to slog, an in-memory ring buffer,
// and an optional JSONL file.
type AuditLogger struct {
	mu      sync.Mutex
	max     int
	entries []AuditEntry
	file    *os.File
	logger  *slog.Logger
}

func NewAuditLogger(maxEntries int, filePath string) (*AuditLogger, error) {
	if maxEntries <= 0 {
		maxEntries = 1000
	}
	var f *os.File
	if filePath != "" {
		var err error
		f, err = os.OpenFile(filePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return nil, err
		}
	}
	return &AuditLogger{
		max:     maxEntries,
		entries: make([]AuditEntry, 0, min(maxEntries, 128)),
		file:    f,
		logger:  slog.New(slog.NewJSONHandler(os.Stderr, nil)),
	}, nil
}

func (a *AuditLogger) Close() error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.file != nil {
		err := a.file.Close()
		a.file = nil
		return err
	}
	return nil
}

func (a *AuditLogger) Record(actor, action, target string, detail map[string]any, err error) {
	if a == nil {
		return
	}
	entry := AuditEntry{
		TimestampMS: time.Now().UnixMilli(),
		Actor:       actor,
		Action:      action,
		Target:      target,
		Detail:      detail,
		OK:          err == nil,
	}
	if err != nil {
		entry.Error = err.Error()
	}
	a.logger.Info("audit",
		"actor", entry.Actor,
		"action", entry.Action,
		"target", entry.Target,
		"ok", entry.OK,
		"error", entry.Error,
		"detail", entry.Detail,
	)

	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.entries) >= a.max {
		copy(a.entries, a.entries[1:])
		a.entries[len(a.entries)-1] = entry
	} else {
		a.entries = append(a.entries, entry)
	}
	if a.file != nil {
		if raw, mErr := json.Marshal(entry); mErr == nil {
			_, _ = a.file.Write(append(raw, '\n'))
		}
	}
}

// Query returns the most recent audit entries (newest first), optionally filtered by action.
func (a *AuditLogger) Query(limit int, actionFilter string) []AuditEntry {
	if a == nil {
		return nil
	}
	if limit <= 0 || limit > a.max {
		limit = 100
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]AuditEntry, 0, min(limit, len(a.entries)))
	for i := len(a.entries) - 1; i >= 0 && len(out) < limit; i-- {
		e := a.entries[i]
		if actionFilter != "" && e.Action != actionFilter {
			continue
		}
		out = append(out, e)
	}
	return out
}
