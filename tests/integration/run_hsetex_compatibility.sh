#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
source "${ROOT}/tests/nonbisync/lib/test_env.sh"
source_bin=${1:?usage: bash run_hsetex_compatibility.sh /path/to/redis-8/redis-server /path/to/redis-7.4.1/redis-server}
target_bin=${2:?missing Redis 7.4.1 server}
base=${ARTIFACT_ROOT:-"$ROOT/.artifacts/tests/hsetex-compatibility"}
mkdir -p "$base"
run_dir=$(mktemp -d "$(cd "$base" && pwd)/run.XXXXXX")
export TEST_PORT_REGISTRY=${TEST_PORT_REGISTRY:-"$run_dir/ports.tsv"}
echo "Artifacts: $run_dir"
(cd "$ROOT" && go build -o "$run_dir/redisGunYu" .)

run_case() (
  mode=$1
  dir="$run_dir/$mode"
  mkdir -p "$dir"
  test_ports_derive "hsetex-$(basename "$run_dir")-$mode"
  src=$(test_port_at 0)
  dst=$(test_port_at 1)
  http=$(test_port_at 2)
  test_ports_require_free hsetex "$src" "$dst" "$http"
  source_pid= target_pid= sync_pid=
  cleanup() {
    for pid in "$sync_pid" "$source_pid" "$target_pid"; do
      if [[ -n "$pid" ]]; then stop_pid "$pid"; fi
    done
  }
  trap cleanup EXIT
  trap 'echo "HSETEX $mode failed at line $LINENO. See $dir" >&2' ERR

  # Measure exact command boundaries without periodic replication PINGs.
  write_standalone_conf "$dir/source" "$src" "repl-ping-replica-period 3600"
  write_standalone_conf "$dir/target" "$dst"
  "$source_bin" "$dir/source/redis.conf" --daemonize no &
  source_pid=$!
  "$target_bin" "$dir/target/redis.conf" --daemonize no &
  target_pid=$!
  printf 'source=%s target=%s\n' "$source_pid" "$target_pid" > "$dir/pids"
  source_cli() { "$(dirname "$source_bin")/redis-cli" -p "$src" --raw -e "$@"; }
  target_cli() { "$(dirname "$target_bin")/redis-cli" -p "$dst" --raw -e "$@"; }
  info_field() { awk -F: -v key="$1" '$1 == key { sub(/\r$/, "", $2); print $2 }'; }
  PATH="$(dirname "$source_bin"):$PATH" wait_for_ping "$src"
  PATH="$(dirname "$target_bin"):$PATH" wait_for_ping "$dst"
  source_cli INFO server > "$dir/source.info"
  target_cli INFO server > "$dir/target.info"
  [[ $(info_field process_id < "$dir/source.info") == "$source_pid" ]]
  [[ $(info_field process_id < "$dir/target.info") == "$target_pid" ]]
  version=$(info_field redis_version < "$dir/source.info")
  [[ "$version" == 8.0.0 || "$version" == 8.6.2 ]]
  [[ $(info_field redis_version < "$dir/target.info") == 7.4.1 ]]
  [[ $(source_cli SET seed ready) == OK ]]
  write_syncer_conf "$dir/template.yaml" "$http" "127.0.0.1:$src" standalone "127.0.0.1:$dst" standalone "$dir/store" "$mode"
  # Let GunYu discover both live versions instead of using the common fixture's overrides.
  sed '/^    version:/d' "$dir/template.yaml" > "$dir/sync.yaml"
  "$run_dir/redisGunYu" -cmd sync -conf "$dir/sync.yaml" > "$dir/gunyu.log" 2>&1 &
  sync_pid=$!
  echo "gunyu=$sync_pid" >> "$dir/pids"
  for _ in $(seq 1 150); do
    [[ $(target_cli GET seed) == ready ]] && break
    sleep 0.1
  done
  [[ $(target_cli GET seed) == ready ]]

  [[ $(source_cli INCR before) == 1 ]]
  source_cli INFO replication > "$dir/before.info"
  run_id=$(info_field master_replid < "$dir/before.info")
  before=$(info_field master_repl_offset < "$dir/before.info")
  [[ "$run_id" =~ ^[0-9a-f]{40}$ && "$before" =~ ^[0-9]+$ ]]
  cp_key=$(target_cli HGET redis-gunyu-checkpoint-hash "$run_id")
  [[ -n "$cp_key" ]]
  checkpoint() { target_cli HGET "$cp_key" "${run_id}_offset"; }
  for _ in $(seq 1 150); do
    confirmed=$(checkpoint)
    [[ "$confirmed" == "$before" && $(target_cli GET before) == 1 ]] && break
    sleep 0.1
  done
  [[ "$confirmed" == "$before" && $(target_cli GET before) == 1 ]]
  [[ $(source_cli HSETEX hash PX 300000 FIELDS 1 field value) == 1 ]]
  end=$(source_cli INFO replication | info_field master_repl_offset)
  [[ $(source_cli INCR after) == 1 ]]
  for _ in $(seq 1 100); do
    kill -0 "$sync_pid" 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 "$sync_pid" 2>/dev/null; then echo "GunYu kept running after HSETEX" >&2; exit 1; fi
  if wait "$sync_pid"; then echo "GunYu exited successfully after HSETEX" >&2; exit 1; fi
  sync_pid=
  # The same error can be logged at several layers. Count only completed AOF attempts.
  rejected=$(sed -n '/send aof done/s/.*target Redis 7\.4\.1 does not support HSETEX at source offset \([0-9][0-9]*\).*/\1/p' "$dir/gunyu.log")
  last=$(checkpoint)
  printf 'source_before=%s source_hsetex_end=%s rejected=%s final_checkpoint=%s\n' "$before" "$end" "$rejected" "$last" > "$dir/offsets.txt"
  [[ "$end" =~ ^[0-9]+$ && "$rejected" == "$end" && "$last" == "$before" ]]
  (( before < end ))
  [[ $(target_cli GET before) == 1 && $(target_cli HEXISTS hash field) == 0 && $(target_cli EXISTS after) == 0 ]]
  printf 'PASS explicit rejection: %s -> 7.4.1 %s, run_id=%s confirmed_before=%s rejected=%s final_checkpoint=%s\n' \
    "$version" "$mode" "$run_id" "$confirmed" "$rejected" "$last" | tee "$dir/result.txt"
)

run_case sync
run_case pipeline
