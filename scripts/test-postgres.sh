#!/usr/bin/env bash
set -euo pipefail

_AFDATA_BASH_SOURCE="$("${AFDATA_BIN:-afdata}" shell bash)"
source /dev/stdin <<<"$_AFDATA_BASH_SOURCE"
unset _AFDATA_BASH_SOURCE

_args=""
afdata_resolve _args --spec-file - --spec-format yaml -- "$@" <<'YAML'
name: test-postgres.sh
about: Run the tests that need PostgreSQL against a disposable server
YAML

# Show a command's output only when it fails.
run_quiet() {
  local output="" status=0
  output="$("$@" 2>&1)" || status=$?
  if [ "$status" -ne 0 ]; then
    afdata_error child_process_failed "Child process failed" \
      --field command --text="${1##*/}" --field exit_code --json="$status" \
      --field output --text="$output"
  fi
}

project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_dir"
runtime=""
container_name="synapse-test-postgres-$$"
cleanup() {
  if [ -n "$runtime" ]; then
    "$runtime" stop "$container_name" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# The first installed runtime whose service answers.
find_runtime() {
  if command -v container >/dev/null 2>&1 && container system status >/dev/null 2>&1; then
    runtime=container
  elif command -v podman >/dev/null 2>&1 && podman info >/dev/null 2>&1; then
    runtime=podman
  elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    runtime=docker
  fi
}

if [ -z "${SYNAPSE_TEST_POSTGRES_URL_SECRET:-}" ]; then
  find_runtime
  if [ -z "$runtime" ]; then
    afdata_error postgres_fixture_unavailable "No container runtime is running" \
      --hint "start Apple container, Podman, or Docker, or set SYNAPSE_TEST_POSTGRES_URL_SECRET"
  fi
  port=$((20000 + RANDOM % 20000))
  afdata_log info "Starting a disposable PostgreSQL 18" --field runtime --text="$runtime"
  run_quiet "$runtime" run --detach --rm --name "$container_name" \
    --publish "127.0.0.1:$port:5432" --env POSTGRES_HOST_AUTH_METHOD=trust \
    docker.io/library/postgres:18
  ready=false
  for _ in {1..60}; do
    # Over TCP: the temporary server of the first start only has a socket.
    if "$runtime" exec "$container_name" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
      ready=true
      break
    fi
    sleep 1
  done
  if [ "$ready" != true ]; then
    afdata_error postgres_fixture_unavailable "PostgreSQL did not become ready"
  fi
  export SYNAPSE_TEST_POSTGRES_URL_SECRET="postgres://postgres@127.0.0.1:$port/postgres"
fi

afdata_log info "Running the tests that need PostgreSQL"
cargo test --all-features postgres_contract -- --ignored --test-threads=4 >&2
afdata_result "PostgreSQL tests passed"
