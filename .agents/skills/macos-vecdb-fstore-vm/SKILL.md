---
name: macos-vecdb-fstore-vm
description: >-
  Build, run, and verify vecdb with FStore and FHA (-tags='fstore fha') on Apple Silicon macOS
  using a native ARM64 Ubuntu 24.04 Lima VM (Apple vz + virtiofs). Use this skill whenever the
  user wants to set up the Linux build/runtime environment on macOS, compile Apache bRPC + FStore
  + libfstore_c.so, compile vecdb with FStore/FHA tags, or run scripts/fstore-onebox.py end-to-end
  verification on a Mac.
---

# macOS Apple Silicon `vecdb + FStore` Linux VM Workflow

FStore and `FStore/bindings/go/fha` require Linux-only kernel APIs (`<linux/futex.h>`, `O_TMPFILE`,
Linux `fgetxattr`/`fsetxattr`/`lgetxattr`, `fdatasync`, `CLOCK_BOOTTIME`) plus C++20 and Apache bRPC.
On Apple Silicon macOS, run everything natively at full ARM64 speed inside a Lima `vz` Ubuntu 24.04 VM
without needing Docker Desktop or Rosetta emulation.

## Helper Script

Use [macos-fstore-vm.sh](../../../scripts/macos-fstore-vm.sh) (idempotent; auto-uses `arch -arm64` even if
invoked from an x86_64/Rosetta shell).

## Quick Workflow

1. **Check current VM & toolchain status**:
   ```bash
   scripts/macos-fstore-vm.sh status
   ```
2. **Full one-command setup + build + 9-node cluster verification**:
   ```bash
   scripts/macos-fstore-vm.sh all
   ```
3. **Or run individual stages as needed**:
   - Provision Lima ARM64 (`~/.local/lima`), boot `vecdb-linux` (`vz` + `virtiofs`), install Ubuntu C++20 deps + Go 1.24.4 + Apache bRPC 1.11.0 (`/opt/brpc`):
     ```bash
     scripts/macos-fstore-vm.sh up
     ```
   - Compile FStore on VM ext4 (`~/build-fstore`), install `libfstore_c.so` + headers to `/opt/fstore`, and run FStore CTests:
     ```bash
     scripts/macos-fstore-vm.sh build-fstore
     ```
   - Compile `vecdb` (`-tags='fstore fha'`, `GOWORK=$PWD/go.work.fstore`) and run Go `-race` tests:
     ```bash
     scripts/macos-fstore-vm.sh build-vecdb
     ```
   - Run the real 9-process onebox verification (`5 FServer + 3 FMeta + 1 FMaster + FHA failover + vector-server HTTP crash/restart`):
     ```bash
     scripts/macos-fstore-vm.sh verify
     ```
     Optional failback fault injection: `VECDB_FHA_FAILBACK_FAULT=step` or `VECDB_FHA_FAILBACK_FAULT=kill`.
4. **Lifecycle & ad-hoc Linux commands**:
   ```bash
   scripts/macos-fstore-vm.sh shell
   scripts/macos-fstore-vm.sh exec uname -a
   scripts/macos-fstore-vm.sh stop
   scripts/macos-fstore-vm.sh start
   ```

## Key Design Notes & Gotchas

- **Avoid Rosetta trap**: Even if Homebrew or the calling terminal runs under x86_64 Rosetta, Lima's Apple
  `vz` driver requires a native `arm64` `limactl` binary launched via `arch -arm64`. The script enforces this automatically.
- **Keep build/data directories on VM ext4**: `FSTORE_BUILD_DIR` defaults to `$HOME/build-fstore` inside the VM and
  onebox artifacts write to `/tmp/vecdb-fha-onebox-<ts>` so `O_TMPFILE`, `xattr`, and `fdatasync` run on real Linux ext4
  and host git trees remain clean.
- **Keep `FStore` and `vecdb` siblings**: `go.work.fstore` expects `../FStore/bindings/go` relative to `vecdb`.
  Override `WORKSPACE_ROOT`, `VECDB_DIR`, or `FSTORE_DIR` env vars if your layout differs.
- **Verification Criteria**:
  - `build-fstore`: 5/5 FStore CTests (`vecdb_metadata`, `permanent_delete`, `c_abi`, `c_header`, `go_sdk`) PASS.
  - `build-vecdb`: `internal/blobstate` and `cmd/vector-server` `-race -tags='fstore fha'` PASS; `/tmp/vecdb-fha.test`, `/tmp/vector-server-fha`, `/tmp/fstore-migrate` exist.
  - `verify`: `scripts/fstore-onebox.py` exits 0 with `PASS fha-journal`, `PASS adapter`, `PASS write-before-crash`, `PASS recover-after-crash`, `PASS recover-after-rejoin`, `PASS FHA two-process SIGSTOP...`, and `PASS vector-server HTTP API and process crash/restart on FStore only`.
