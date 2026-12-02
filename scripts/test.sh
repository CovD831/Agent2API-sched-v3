#!/usr/bin/env bash
# Reproducible local build check & test runner for the Agent2API workspace.
#
# Creates a temporary stub for the desktop crate root (`desktop-tauri/src-tauri/src/lib.rs`)
# only when absent so `cargo check` / `cargo test` succeed cleanly without dirtying git status.
#
# Usage:
#   ./scripts/test.sh            # standard online / cached cargo run
#   ./scripts/test.sh --offline  # offline verification against locked dependencies
#   AGENT2API_USE_LOCAL_PROTOCOL=1 ./scripts/test.sh
#     # override agent2api-provider-protocol with ./Agent2Providers/crates/provider-protocol
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MANIFEST="$REPO_ROOT/desktop-tauri/src-tauri/Cargo.toml"
STUB_DIR="$REPO_ROOT/desktop-tauri/src-tauri/src"
STUB_CREATED=0

cleanup() {
  if [ "$STUB_CREATED" -eq 1 ]; then
    rm -rf "$STUB_DIR"
  fi
}
trap cleanup EXIT

if [ ! -e "$STUB_DIR" ]; then
  mkdir -p "$STUB_DIR"
  : > "$STUB_DIR/lib.rs"
  STUB_CREATED=1
fi

EXTRA_CONFIG=()
if [ "${AGENT2API_USE_LOCAL_PROTOCOL:-0}" = "1" ] \
  && [ -f "$REPO_ROOT/Agent2Providers/crates/provider-protocol/Cargo.toml" ]; then
  EXTRA_CONFIG+=(
    --config
    "patch.\"https://github.com/ProvidersPlugin/Agent2Providers\".agent2api-provider-protocol.path=\"$REPO_ROOT/Agent2Providers/crates/provider-protocol\""
  )
fi

cargo check --manifest-path "$MANIFEST" ${EXTRA_CONFIG[@]+"${EXTRA_CONFIG[@]}"} ${1+"$@"} -p agent2api-server --lib --bins
cargo test --manifest-path "$MANIFEST" ${EXTRA_CONFIG[@]+"${EXTRA_CONFIG[@]}"} ${1+"$@"} -p llm-pool-scheduler
cargo test --manifest-path "$MANIFEST" ${EXTRA_CONFIG[@]+"${EXTRA_CONFIG[@]}"} ${1+"$@"} -p agent2api-server --lib
