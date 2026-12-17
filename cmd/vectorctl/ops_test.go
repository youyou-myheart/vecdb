package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseOpsCommand(t *testing.T) {
	cases := []struct {
		name       string
		args       []string
		wantMethod string
		wantPath   string
		wantRaw    bool
		wantErr    bool
	}{
		{"empty", nil, "", "", false, true},
		{"unknown", []string{"bogus"}, "", "", false, true},
		{"overview", []string{"overview"}, "GET", "/v1/admin/overview", false, false},
		{"overview_extra", []string{"overview", "x"}, "", "", false, true},
		{"partitions", []string{"partitions"}, "GET", "/v1/admin/partitions", false, false},
		{"partitions_extra", []string{"partitions", "x"}, "", "", false, true},
		{"partition_missing_action", []string{"partition"}, "", "", false, true},
		{"partition_bad_action", []string{"partition", "drop", "--id", "0"}, "", "", false, true},
		{"partition_missing_id", []string{"partition", "sync"}, "", "", false, true},
		{"partition_sync", []string{"partition", "sync", "--id", "2"}, "POST", "/v1/admin/partitions/2/sync", false, false},
		{"partition_checkpoint", []string{"partition", "checkpoint", "--id", "0"}, "POST", "/v1/admin/partitions/0/checkpoint", false, false},
		{"partition_rebuild", []string{"partition", "rebuild", "--id", "1"}, "POST", "/v1/admin/partitions/1/rebuild", false, false},
		{"config_missing", []string{"config"}, "", "", false, true},
		{"config_get", []string{"config", "get"}, "GET", "/v1/admin/config", false, false},
		{"config_get_extra", []string{"config", "get", "x"}, "", "", false, true},
		{"config_set_empty", []string{"config", "set"}, "", "", false, true},
		{"config_set_bad_bool", []string{"config", "set", "--read-only", "maybe"}, "", "", false, true},
		{"config_set_all", []string{
			"config", "set",
			"--read-only", "true",
			"--read-only-reason", "maint",
			"--default-ef-search", "128",
			"--slow-query-ms", "50",
			"--slow-write-ms", "20",
			"--mutation-group-records", "64",
			"--mutation-group-bytes", "4194304",
			"--sync-interval-ms", "250",
		}, "PATCH", "/v1/admin/config", false, false},
		{"config_bad_action", []string{"config", "reset"}, "", "", false, true},
		{"readonly_missing", []string{"readonly"}, "", "", false, true},
		{"readonly_enable", []string{"readonly", "enable", "--reason", "upgrade"}, "POST", "/v1/admin/readonly", false, false},
		{"readonly_disable", []string{"readonly", "disable"}, "POST", "/v1/admin/readonly", false, false},
		{"audit_default", []string{"audit"}, "GET", "/v1/admin/audit?limit=50", false, false},
		{"audit_filtered", []string{"audit", "--limit", "10", "--action", "set_read_only"}, "GET", "/v1/admin/audit?action=set_read_only&limit=10", false, false},
		{"audit_bad_limit", []string{"audit", "--limit", "0"}, "", "", false, true},
		{"metrics_default", []string{"metrics"}, "GET", "/metrics", true, false},
		{"metrics_local", []string{"metrics", "--scope", "local"}, "GET", "/metrics?scope=local", true, false},
		{"metrics_extra", []string{"metrics", "extra"}, "", "", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var errBuf bytes.Buffer
			method, path, body, raw, err := parseOpsCommand(tc.args, &errBuf)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for args %v, got method=%s path=%s", tc.args, method, path)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %v: %v", tc.args, err)
			}
			if method != tc.wantMethod || path != tc.wantPath || raw != tc.wantRaw {
				t.Fatalf("got (%s, %s, raw=%v), want (%s, %s, raw=%v)", method, path, raw, tc.wantMethod, tc.wantPath, tc.wantRaw)
			}
			if tc.name == "config_set_all" {
				patch, ok := body.(map[string]any)
				if !ok || len(patch) != 8 || patch["read_only"] != true || patch["default_ef_search"] != 128 {
					t.Fatalf("unexpected config patch body: %#v", body)
				}
			}
		})
	}
}

func TestParseFStoreCommand(t *testing.T) {
	cases := []struct {
		name       string
		args       []string
		wantMethod string
		wantPath   string
		wantErr    bool
	}{
		{"empty", nil, "", "", true},
		{"unknown", []string{"nope"}, "", "", true},
		{"status", []string{"status"}, "GET", "/v1/admin/fstore/status", false},
		{"status_extra", []string{"status", "x"}, "", "", true},
		{"server_missing", []string{"server"}, "", "", true},
		{"server_missing_id", []string{"server", "drain"}, "", "", true},
		{"server_drain", []string{"server", "drain", "--id", "s0"}, "POST", "/v1/admin/fstore/server/state", false},
		{"server_undrain", []string{"server", "undrain", "--id", "s0"}, "POST", "/v1/admin/fstore/server/state", false},
		{"server_traffic_zero", []string{"server", "traffic", "--id", "s0"}, "", "", true},
		{"server_traffic", []string{"server", "traffic", "--id", "s0", "--bytes-per-sec", "1048576"}, "POST", "/v1/admin/fstore/server/traffic", false},
		{"server_bad_action", []string{"server", "kill", "--id", "s0"}, "", "", true},
		{"fmeta_missing", []string{"fmeta"}, "", "", true},
		{"fmeta_missing_id", []string{"fmeta", "drain"}, "", "", true},
		{"fmeta_drain", []string{"fmeta", "drain", "--id", "m0"}, "POST", "/v1/admin/fstore/fmeta/drain", false},
		{"fmeta_undrain", []string{"fmeta", "undrain", "--id", "m0"}, "POST", "/v1/admin/fstore/fmeta/drain", false},
		{"recovery_bad", []string{"recovery", "stop"}, "", "", true},
		{"recovery_pause", []string{"recovery", "pause"}, "POST", "/v1/admin/fstore/recovery/pause", false},
		{"recovery_resume", []string{"recovery", "resume"}, "POST", "/v1/admin/fstore/recovery/pause", false},
		{"probe_all", []string{"probe"}, "POST", "/v1/admin/fstore/probe", false},
		{"probe_one", []string{"probe", "--id", "s1"}, "POST", "/v1/admin/fstore/probe", false},
		{"probe_extra", []string{"probe", "extra"}, "", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var errBuf bytes.Buffer
			method, path, body, err := parseFStoreCommand(tc.args, &errBuf)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %v", tc.args)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %v: %v", tc.args, err)
			}
			if method != tc.wantMethod || path != tc.wantPath {
				t.Fatalf("got (%s, %s), want (%s, %s)", method, path, tc.wantMethod, tc.wantPath)
			}
			if tc.name == "server_drain" {
				m := body.(map[string]any)
				if m["server_id"] != "s0" || m["disabled"] != true {
					t.Fatalf("unexpected body: %#v", m)
				}
			}
			if tc.name == "probe_one" {
				m := body.(map[string]any)
				if !strings.EqualFold(m["server_id"].(string), "s1") {
					t.Fatalf("unexpected probe body: %#v", m)
				}
			}
		})
	}
}
