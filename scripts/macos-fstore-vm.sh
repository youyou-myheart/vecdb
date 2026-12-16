#!/usr/bin/env bash
# Manage a native Apple Silicon ARM64 Ubuntu 24.04 Linux VM (via Lima + Apple vz)
# to build and verify FStore + vecdb (-tags='fstore fha') on macOS.
#
# Usage:
#   scripts/macos-fstore-vm.sh <command> [args...]
#
# Commands:
#   up            Install ARM64 Lima (if needed), start VM, and provision C++20/bRPC/Go
#   build-fstore  Compile FStore in VM ext4, install libfstore_c SDK to /opt/fstore, run CTests
#   build-vecdb   Compile vecdb (-tags='fstore fha') binaries and run Go -race tests
#   verify        Run real 9-node FStore + vecdb FHA onebox verification (scripts/fstore-onebox.py)
#   all           Run up -> build-fstore -> build-vecdb -> verify end-to-end
#   shell         Open an interactive Linux shell inside the VM
#   exec <cmd..>  Execute a command inside the VM
#   status        Show Lima VM status and installed toolchain versions
#   start|stop    Start or stop the VM without destroying disk state
#   destroy       Delete the Lima VM instance
#   help          Show this help message
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_VECDB_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
if [[ ! -f "${DEFAULT_VECDB_DIR}/go.mod" ]]; then
  DEFAULT_VECDB_DIR="${HOME}/.gemini/antigravity/scratch/vecdb"
fi
DEFAULT_WORKSPACE_ROOT="$(cd "${DEFAULT_VECDB_DIR}/.." && pwd)"

LIMA_INSTANCE="${LIMA_INSTANCE:-vecdb-linux}"
LIMA_HOME_DIR="${LIMA_HOME_DIR:-${HOME}/.local/lima}"
LIMA_VERSION="${LIMA_VERSION:-2.3.1}"
VM_CPUS="${VM_CPUS:-8}"
VM_MEMORY="${VM_MEMORY:-12GiB}"
VM_DISK="${VM_DISK:-40GiB}"
UBUNTU_IMAGE_URL="${UBUNTU_IMAGE_URL:-https://cloud-images.ubuntu.com/releases/24.04/release/ubuntu-24.04-server-cloudimg-arm64.img}"

WORKSPACE_ROOT="${WORKSPACE_ROOT:-${DEFAULT_WORKSPACE_ROOT}}"
VECDB_DIR="${VECDB_DIR:-${DEFAULT_VECDB_DIR}}"
FSTORE_DIR="${FSTORE_DIR:-${WORKSPACE_ROOT}/FStore}"
FSTORE_BUILD_DIR="${FSTORE_BUILD_DIR:-\$HOME/build-fstore}"

GO_VERSION="${GO_VERSION:-1.24.4}"
BRPC_VERSION="${BRPC_VERSION:-1.11.0}"
BRPC_PREFIX="${BRPC_PREFIX:-/opt/brpc}"
FSTORE_PREFIX="${FSTORE_PREFIX:-/opt/fstore}"
VECDB_TEST_BIN="${VECDB_TEST_BIN:-/tmp/vecdb-fha.test}"
VECDB_SERVER_BIN="${VECDB_SERVER_BIN:-/tmp/vector-server-fha}"
VECDB_MIGRATE_BIN="${VECDB_MIGRATE_BIN:-/tmp/fstore-migrate}"

usage() {
  sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'
}

require_macos_arm64() {
  if [[ "$(uname -s)" != "Darwin" ]]; then
    echo "ERROR: This script is intended for macOS (Apple Silicon) hosts." >&2
    exit 1
  fi
  if ! arch -arm64 true >/dev/null 2>&1; then
    echo "ERROR: Apple Silicon (arm64) execution is required for Lima Apple vz driver." >&2
    exit 1
  fi
}

limactl_bin() {
  if [[ -x "${LIMA_HOME_DIR}/bin/limactl" ]]; then
    echo "${LIMA_HOME_DIR}/bin/limactl"
    return
  fi
  if command -v limactl >/dev/null 2>&1; then
    local found
    found="$(command -v limactl)"
    if file "${found}" | grep -q 'arm64'; then
      echo "${found}"
      return
    fi
  fi
  echo "${LIMA_HOME_DIR}/bin/limactl"
}

run_limactl() {
  local bin
  bin="$(limactl_bin)"
  arch -arm64 "${bin}" "$@"
}

ensure_lima_installed() {
  local bin
  bin="$(limactl_bin)"
  if [[ -x "${bin}" ]]; then
    return
  fi
  echo "==> Installing native ARM64 Lima v${LIMA_VERSION} into ${LIMA_HOME_DIR}"
  mkdir -p "${LIMA_HOME_DIR}"
  local tmp_tgz="/tmp/lima-${LIMA_VERSION}-Darwin-arm64.tar.gz"
  curl -fsSL "https://github.com/lima-vm/lima/releases/download/v${LIMA_VERSION}/lima-${LIMA_VERSION}-Darwin-arm64.tar.gz" -o "${tmp_tgz}"
  tar -xzf "${tmp_tgz}" -C "${LIMA_HOME_DIR}"
  rm -f "${tmp_tgz}"
  run_limactl --version
}

vm_status() {
  run_limactl list --format '{{.Name}}={{.Status}}' 2>/dev/null | awk -F= -v name="${LIMA_INSTANCE}" '$1==name {print $2}'
}

ensure_vm_running() {
  ensure_lima_installed
  local st
  st="$(vm_status)"
  if [[ "${st}" == "Running" ]]; then
    return
  fi
  if [[ -n "${st}" ]]; then
    echo "==> Starting existing Lima VM '${LIMA_INSTANCE}' (current status: ${st})"
    run_limactl start --tty=false "${LIMA_INSTANCE}"
    return
  fi
  echo "==> Creating and booting ARM64 Ubuntu 24.04 Lima VM '${LIMA_INSTANCE}' (vz + virtiofs)"
  local cfg="/tmp/${LIMA_INSTANCE}.lima.yaml"
  cat > "${cfg}" <<EOF
vmType: "vz"
mountType: "virtiofs"
cpus: ${VM_CPUS}
memory: "${VM_MEMORY}"
disk: "${VM_DISK}"
images:
  - location: "${UBUNTU_IMAGE_URL}"
    arch: "aarch64"
mounts:
  - location: "${WORKSPACE_ROOT}"
    writable: true
containerd:
  system: false
  user: false
EOF
  run_limactl start --name="${LIMA_INSTANCE}" --tty=false "${cfg}"
}

vm_exec() {
  run_limactl shell "${LIMA_INSTANCE}" -- bash -lc "$1"
}

cmd_up() {
  require_macos_arm64
  ensure_vm_running
  echo "==> Provisioning Ubuntu toolchain, Go ${GO_VERSION}, and Apache bRPC ${BRPC_VERSION} in '${LIMA_INSTANCE}'"
  vm_exec "
set -euo pipefail
if ! dpkg -s libprotobuf-dev libleveldb-dev libgflags-dev ninja-build cmake >/dev/null 2>&1; then
  sudo apt-get update -qq
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
    build-essential cmake ninja-build pkg-config git curl wget python3 \
    libgflags-dev libprotobuf-dev libprotoc-dev protobuf-compiler \
    libleveldb-dev libssl-dev libsnappy-dev zlib1g-dev libgoogle-glog-dev
fi

if [[ ! -x /usr/local/go/bin/go ]] || ! /usr/local/go/bin/go version | grep -q 'go${GO_VERSION} '; then
  curl -fsSL 'https://go.dev/dl/go${GO_VERSION}.linux-arm64.tar.gz' -o /tmp/go.tar.gz
  sudo rm -rf /usr/local/go
  sudo tar -C /usr/local -xzf /tmp/go.tar.gz
  rm -f /tmp/go.tar.gz
fi
/usr/local/go/bin/go version

if [[ ! -f '${BRPC_PREFIX}/lib/pkgconfig/brpc.pc' ]]; then
  mkdir -p \"\$HOME/src\"
  if [[ ! -d \"\$HOME/src/brpc\" ]]; then
    git clone --depth=1 --branch '${BRPC_VERSION}' https://github.com/apache/brpc.git \"\$HOME/src/brpc\"
  fi
  cmake -S \"\$HOME/src/brpc\" -B \"\$HOME/src/brpc/build\" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX='${BRPC_PREFIX}' \
    -DBUILD_SHARED_LIBS=ON \
    -DBUILD_UNIT_TESTS=OFF \
    -DBUILD_BRPC_TOOLS=OFF \
    -DWITH_GLOG=OFF
  cmake --build \"\$HOME/src/brpc/build\" -j${VM_CPUS}
  sudo cmake --install \"\$HOME/src/brpc/build\"
fi

printf '${BRPC_PREFIX}/lib\n${FSTORE_PREFIX}/lib\n' | sudo tee /etc/ld.so.conf.d/fstore.conf >/dev/null
sudo ldconfig
PKG_CONFIG_PATH='${BRPC_PREFIX}/lib/pkgconfig' pkg-config --modversion brpc
"
  echo "==> VM '${LIMA_INSTANCE}' is provisioned and ready."
}

cmd_build_fstore() {
  require_macos_arm64
  ensure_vm_running
  if [[ ! -d "${FSTORE_DIR}" ]]; then
    echo "ERROR: FStore directory not found at ${FSTORE_DIR} (set FSTORE_DIR=...)" >&2
    exit 1
  fi
  echo "==> Building FStore (${FSTORE_DIR}) and installing C ABI SDK to ${FSTORE_PREFIX}"
  vm_exec "
set -euo pipefail
export PATH='/usr/local/go/bin:'\"\$PATH\"
export PKG_CONFIG_PATH='${BRPC_PREFIX}/lib/pkgconfig:'\"\${PKG_CONFIG_PATH:-}\"
BUILD_DIR=${FSTORE_BUILD_DIR}
cmake -S '${FSTORE_DIR}' -B \"\$BUILD_DIR\" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DFSTORE_GO_EXECUTABLE=/usr/local/go/bin/go \
  -DCMAKE_INSTALL_PREFIX='${FSTORE_PREFIX}'
cmake --build \"\$BUILD_DIR\" -j${VM_CPUS}
sudo cmake --install \"\$BUILD_DIR\"
sudo ldconfig
ctest --test-dir \"\$BUILD_DIR\" -R '^(vecdb_metadata|permanent_delete|c_abi|c_header|go_sdk)\$' --no-tests=error --output-on-failure
"
}

cmd_build_vecdb() {
  require_macos_arm64
  ensure_vm_running
  if [[ ! -d "${VECDB_DIR}" ]]; then
    echo "ERROR: vecdb directory not found at ${VECDB_DIR} (set VECDB_DIR=...)" >&2
    exit 1
  fi
  echo "==> Building vecdb (${VECDB_DIR}) with -tags='fstore fha'"
  vm_exec "
set -euo pipefail
export PATH='/usr/local/go/bin:'\"\$PATH\"
export CGO_ENABLED=1
export CGO_CFLAGS='-I${FSTORE_PREFIX}/include/fstore'
export CGO_LDFLAGS='-L${FSTORE_PREFIX}/lib -Wl,-rpath,${FSTORE_PREFIX}/lib -L${BRPC_PREFIX}/lib -Wl,-rpath,${BRPC_PREFIX}/lib'
export LD_LIBRARY_PATH='${FSTORE_PREFIX}/lib:${BRPC_PREFIX}/lib:'\"\${LD_LIBRARY_PATH:-}\"
cd '${VECDB_DIR}'
export GOWORK=\"\$PWD/go.work.fstore\"
go test -race -tags='fstore fha' -c -o '${VECDB_TEST_BIN}' ./internal/vector
go build -tags='fstore fha' -o '${VECDB_SERVER_BIN}' ./cmd/vector-server
go build -tags='fstore fha' -o '${VECDB_MIGRATE_BIN}' ./cmd/fstore-migrate
go test -race -count=1 -tags='fstore fha' ./internal/blobstate ./cmd/vector-server
ls -lh '${VECDB_TEST_BIN}' '${VECDB_SERVER_BIN}' '${VECDB_MIGRATE_BIN}'
"
}

cmd_verify() {
  require_macos_arm64
  ensure_vm_running
  local fault_env=""
  if [[ -n "${VECDB_FHA_FAILBACK_FAULT:-}" ]]; then
    fault_env="VECDB_FHA_FAILBACK_FAULT=${VECDB_FHA_FAILBACK_FAULT}"
  fi
  echo "==> Running 9-node FStore + vecdb FHA onebox end-to-end verification"
  vm_exec "
set -euo pipefail
export LD_LIBRARY_PATH='${FSTORE_PREFIX}/lib:${BRPC_PREFIX}/lib:'\"\${LD_LIBRARY_PATH:-}\"
BUILD_DIR=${FSTORE_BUILD_DIR}
OUT=\"/tmp/vecdb-fha-onebox-\$(date +%s)\"
cd '${VECDB_DIR}'
${fault_env} VECDB_TEST_FHA=1 VECDB_FSTORE_SERVER_BINARY='${VECDB_SERVER_BIN}' \
  python3 scripts/fstore-onebox.py '${FSTORE_DIR}' \"\$BUILD_DIR\" '${VECDB_TEST_BIN}' \"\$OUT\"
echo \"==> Artifacts saved in VM at: \$OUT\"
"
}

cmd_status() {
  require_macos_arm64
  if [[ ! -x "$(limactl_bin)" ]]; then
    echo "Lima not installed at ${LIMA_HOME_DIR}"
    return
  fi
  run_limactl list
  if [[ "$(vm_status)" == "Running" ]]; then
    vm_exec "
echo 'Kernel:  '\$(uname -srm)
echo 'Go:      '\$(/usr/local/go/bin/go version 2>/dev/null || echo 'not installed')
echo 'bRPC:    '\$(PKG_CONFIG_PATH='${BRPC_PREFIX}/lib/pkgconfig' pkg-config --modversion brpc 2>/dev/null || echo 'not installed')
echo 'FStore:  '\$(ls '${FSTORE_PREFIX}/lib/libfstore_c.so' 2>/dev/null || echo 'not installed')
echo 'vecdb:   '\$(ls -1 '${VECDB_TEST_BIN}' '${VECDB_SERVER_BIN}' 2>/dev/null | tr '\n' ' ' || echo 'not built')
"
  fi
}

cmd="${1:-help}"
shift || true

case "${cmd}" in
  up)           cmd_up ;;
  build-fstore) cmd_build_fstore ;;
  build-vecdb)  cmd_build_vecdb ;;
  verify)       cmd_verify ;;
  all)          cmd_up && cmd_build_fstore && cmd_build_vecdb && cmd_verify ;;
  shell)        require_macos_arm64; ensure_vm_running; run_limactl shell "${LIMA_INSTANCE}" ;;
  exec)         require_macos_arm64; ensure_vm_running; run_limactl shell "${LIMA_INSTANCE}" -- "$@" ;;
  status)       cmd_status ;;
  start)        require_macos_arm64; ensure_lima_installed; run_limactl start --tty=false "${LIMA_INSTANCE}" ;;
  stop)         require_macos_arm64; ensure_lima_installed; run_limactl stop "${LIMA_INSTANCE}" ;;
  destroy)      require_macos_arm64; ensure_lima_installed; run_limactl delete -f "${LIMA_INSTANCE}" ;;
  help|-h|--help) usage ;;
  *)            echo "Unknown command: ${cmd}" >&2; usage >&2; exit 2 ;;
esac
