package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
)

// parseOpsCommand builds the HTTP request for `vectorctl ops ...` subcommands.
// Returns (method, path, body, rawText, err).
func parseOpsCommand(args []string, stderr io.Writer) (string, string, any, bool, error) {
	if len(args) == 0 {
		return "", "", nil, false, errors.New("ops requires a subcommand: overview|partitions|partition|config|readonly|audit|metrics")
	}
	sub := args[0]
	switch sub {
	case "overview":
		if len(args) != 1 {
			return "", "", nil, false, errors.New("ops overview takes no arguments")
		}
		return "GET", "/v1/admin/overview", nil, false, nil
	case "partitions":
		if len(args) != 1 {
			return "", "", nil, false, errors.New("ops partitions takes no arguments")
		}
		return "GET", "/v1/admin/partitions", nil, false, nil
	case "partition":
		if len(args) < 2 {
			return "", "", nil, false, errors.New("ops partition requires action: sync|checkpoint|rebuild")
		}
		action := args[1]
		if action != "sync" && action != "checkpoint" && action != "rebuild" {
			return "", "", nil, false, fmt.Errorf("unknown ops partition action %q (expected sync|checkpoint|rebuild)", action)
		}
		pf := flags("ops partition "+action, stderr)
		id := pf.Int("id", -1, "data partition id (>=0)")
		if err := pf.Parse(args[2:]); err != nil {
			return "", "", nil, false, err
		}
		if pf.NArg() != 0 || *id < 0 {
			return "", "", nil, false, errors.New("--id (>=0) is required")
		}
		return "POST", fmt.Sprintf("/v1/admin/partitions/%d/%s", *id, action), map[string]any{}, false, nil
	case "config":
		if len(args) < 2 {
			return "", "", nil, false, errors.New("ops config requires get or set")
		}
		action := args[1]
		switch action {
		case "get":
			if len(args) != 2 {
				return "", "", nil, false, errors.New("ops config get takes no arguments")
			}
			return "GET", "/v1/admin/config", nil, false, nil
		case "set":
			cf := flags("ops config set", stderr)
			readOnly := cf.String("read-only", "", "true|false")
			readOnlyReason := cf.String("read-only-reason", "", "maintenance reason")
			defEF := cf.Int("default-ef-search", -1, "default ef_search (0..4096)")
			slowQ := cf.Int64("slow-query-ms", -1, "slow query log threshold ms (0 disables)")
			slowW := cf.Int64("slow-write-ms", -1, "slow write log threshold ms (0 disables)")
			grpRec := cf.Int("mutation-group-records", -1, "local group commit max records (1..1024)")
			grpBytes := cf.Int("mutation-group-bytes", -1, "local group commit max bytes")
			syncMS := cf.Int64("sync-interval-ms", -1, "background HNSW sync interval ms (50..60000)")
			if err := cf.Parse(args[2:]); err != nil {
				return "", "", nil, false, err
			}
			if cf.NArg() != 0 {
				return "", "", nil, false, errors.New("ops config set does not accept positional arguments")
			}
			patch := map[string]any{}
			var parseErr error
			cf.Visit(func(f *flag.Flag) {
				switch f.Name {
				case "read-only":
					v, err := strconv.ParseBool(*readOnly)
					if err != nil {
						parseErr = errors.New("--read-only must be true or false")
						return
					}
					patch["read_only"] = v
				case "read-only-reason":
					patch["read_only_reason"] = *readOnlyReason
				case "default-ef-search":
					patch["default_ef_search"] = *defEF
				case "slow-query-ms":
					patch["slow_query_ms"] = *slowQ
				case "slow-write-ms":
					patch["slow_write_ms"] = *slowW
				case "mutation-group-records":
					patch["mutation_group_records"] = *grpRec
				case "mutation-group-bytes":
					patch["mutation_group_bytes"] = *grpBytes
				case "sync-interval-ms":
					patch["sync_interval_ms"] = *syncMS
				}
			})
			if parseErr != nil {
				return "", "", nil, false, parseErr
			}
			if len(patch) == 0 {
				return "", "", nil, false, errors.New("ops config set requires at least one parameter flag")
			}
			return "PATCH", "/v1/admin/config", patch, false, nil
		default:
			return "", "", nil, false, fmt.Errorf("unknown ops config action %q (expected get|set)", action)
		}
	case "readonly":
		if len(args) < 2 || (args[1] != "enable" && args[1] != "disable") {
			return "", "", nil, false, errors.New("ops readonly requires enable or disable")
		}
		enabled := args[1] == "enable"
		rf := flags("ops readonly "+args[1], stderr)
		reason := rf.String("reason", "", "maintenance reason")
		if err := rf.Parse(args[2:]); err != nil {
			return "", "", nil, false, err
		}
		if rf.NArg() != 0 {
			return "", "", nil, false, errors.New("unexpected positional arguments")
		}
		return "POST", "/v1/admin/readonly", map[string]any{"enabled": enabled, "reason": *reason}, false, nil
	case "audit":
		af := flags("ops audit", stderr)
		limit := af.Int("limit", 50, "max entries (1..1000)")
		action := af.String("action", "", "filter by action name")
		if err := af.Parse(args[1:]); err != nil {
			return "", "", nil, false, err
		}
		if af.NArg() != 0 || *limit < 1 || *limit > 1000 {
			return "", "", nil, false, errors.New("invalid ops audit arguments")
		}
		q := url.Values{"limit": {fmt.Sprint(*limit)}}
		if strings.TrimSpace(*action) != "" {
			q.Set("action", strings.TrimSpace(*action))
		}
		return "GET", "/v1/admin/audit?" + q.Encode(), nil, false, nil
	case "metrics":
		mf := flags("ops metrics", stderr)
		scope := mf.String("scope", "", "optional scope: local")
		if err := mf.Parse(args[1:]); err != nil {
			return "", "", nil, false, err
		}
		if mf.NArg() != 0 {
			return "", "", nil, false, errors.New("ops metrics takes no positional arguments")
		}
		path := "/metrics"
		if *scope != "" {
			path += "?scope=" + url.QueryEscape(*scope)
		}
		return "GET", path, nil, true, nil
	default:
		return "", "", nil, false, fmt.Errorf("unknown ops subcommand %q", sub)
	}
}

// parseFStoreCommand builds the HTTP request for `vectorctl fstore ...` subcommands
// (proxied through vector-server's unified control-plane API with audit logging).
func parseFStoreCommand(args []string, stderr io.Writer) (string, string, any, error) {
	if len(args) == 0 {
		return "", "", nil, errors.New("fstore requires a subcommand: status|server|fmeta|recovery|probe")
	}
	switch args[0] {
	case "status":
		if len(args) != 1 {
			return "", "", nil, errors.New("fstore status takes no arguments")
		}
		return "GET", "/v1/admin/fstore/status", nil, nil
	case "server":
		if len(args) < 2 {
			return "", "", nil, errors.New("fstore server requires drain|undrain|traffic")
		}
		action := args[1]
		sf := flags("fstore server "+action, stderr)
		id := sf.String("id", "", "FServer ID (e.g. s0)")
		rate := sf.Uint64("bytes-per-sec", 0, "traffic rate limit in bytes/sec")
		if err := sf.Parse(args[2:]); err != nil {
			return "", "", nil, err
		}
		if sf.NArg() != 0 || *id == "" {
			return "", "", nil, errors.New("--id is required")
		}
		switch action {
		case "drain":
			return "POST", "/v1/admin/fstore/server/state", map[string]any{"server_id": *id, "disabled": true}, nil
		case "undrain":
			return "POST", "/v1/admin/fstore/server/state", map[string]any{"server_id": *id, "disabled": false}, nil
		case "traffic":
			if *rate == 0 {
				return "", "", nil, errors.New("--bytes-per-sec must be positive")
			}
			return "POST", "/v1/admin/fstore/server/traffic", map[string]any{"server_id": *id, "bytes_per_second": *rate}, nil
		default:
			return "", "", nil, fmt.Errorf("unknown fstore server action %q (expected drain|undrain|traffic)", action)
		}
	case "fmeta":
		if len(args) < 2 || (args[1] != "drain" && args[1] != "undrain") {
			return "", "", nil, errors.New("fstore fmeta requires drain or undrain")
		}
		draining := args[1] == "drain"
		mf := flags("fstore fmeta "+args[1], stderr)
		id := mf.String("id", "", "FMeta node ID (e.g. m0)")
		if err := mf.Parse(args[2:]); err != nil {
			return "", "", nil, err
		}
		if mf.NArg() != 0 || *id == "" {
			return "", "", nil, errors.New("--id is required")
		}
		return "POST", "/v1/admin/fstore/fmeta/drain", map[string]any{"node_id": *id, "draining": draining}, nil
	case "recovery":
		if len(args) != 2 || (args[1] != "pause" && args[1] != "resume") {
			return "", "", nil, errors.New("fstore recovery requires pause or resume")
		}
		return "POST", "/v1/admin/fstore/recovery/pause", map[string]any{"paused": args[1] == "pause"}, nil
	case "probe":
		pf := flags("fstore probe", stderr)
		id := pf.String("id", "", "optional FServer ID (empty probes all)")
		if err := pf.Parse(args[1:]); err != nil {
			return "", "", nil, err
		}
		if pf.NArg() != 0 {
			return "", "", nil, errors.New("fstore probe takes no positional arguments")
		}
		return "POST", "/v1/admin/fstore/probe", map[string]any{"server_id": *id}, nil
	default:
		return "", "", nil, fmt.Errorf("unknown fstore subcommand %q", args[0])
	}
}
