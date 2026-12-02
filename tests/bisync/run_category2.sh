#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP_ROOT="${TMPDIR:-/tmp}/redisgunyu-bisync-cat2"
source "${ROOT}/tests/bisync/lib/redis_env.sh"
source "${ROOT}/tests/lib/test_ports.sh"
require_test_commands go redis-server redis-cli curl
TEST_PREFIX="${TEST_PREFIX:-bisync:cat2:$(date +%s)}"
SCENARIOS="${SCENARIOS:-sync,pipeline,parallel}"
test_ports_derive bisync-category2
# Test-only hook: print the resolved listen ports and exit. The nightly runner
# uses this to learn which ports a case will use before it runs.
if [[ -n "${REDIS_GUNYU_TEST_PORTS_DUMP:-}" ]]; then
  grep -oE '\$\{?[A-Z0-9_]+:-\$\(test_port_at [0-9]+\)\}?' "$0"     | grep -oE 'test_port_at [0-9]+' | awk -v base="${TEST_PORT_OFFSET}" '{print base + $2}' | sort -nu
  exit 0
fi
SERIAL_SRC_BASE="${SERIAL_SRC_BASE:-$(test_port_at 0)}"
SERIAL_DST_BASE="${SERIAL_DST_BASE:-$(test_port_at 3)}"
SERIAL_FWD_HTTP_PORT="${SERIAL_FWD_HTTP_PORT:-$(test_port_at 6)}"
SERIAL_REV_HTTP_PORT="${SERIAL_REV_HTTP_PORT:-$(test_port_at 7)}"
ORDERED_SRC_BASE="${ORDERED_SRC_BASE:-$(test_port_at 8)}"
ORDERED_DST_BASE="${ORDERED_DST_BASE:-$(test_port_at 11)}"
ORDERED_FWD_HTTP_PORT="${ORDERED_FWD_HTTP_PORT:-$(test_port_at 14)}"
ORDERED_REV_HTTP_PORT="${ORDERED_REV_HTTP_PORT:-$(test_port_at 15)}"
PIPELINE_SRC_BASE="${PIPELINE_SRC_BASE:-$(test_port_at 16)}"
PIPELINE_DST_BASE="${PIPELINE_DST_BASE:-$(test_port_at 19)}"
PIPELINE_FWD_HTTP_PORT="${PIPELINE_FWD_HTTP_PORT:-$(test_port_at 22)}"
PIPELINE_REV_HTTP_PORT="${PIPELINE_REV_HTTP_PORT:-$(test_port_at 23)}"
FWD_PID=""
REV_PID=""
REDIS_SERVER_BIN="$(resolve_redis_server_bin REDIS_SERVER_BIN REDIS_DEPLOY_ROOT)"
REDIS_PIDS=()

if [[ ! "${SCENARIOS}" =~ ^(sync|pipeline|parallel)(,(sync|pipeline|parallel))*$ ]]; then
  echo "unknown category2 scenarios: ${SCENARIOS}" >&2
  exit 2
fi

# Keep evidence from earlier or concurrent runs using the same TMPDIR.
if ! mkdir "${TMP_ROOT}" 2>/dev/null; then
  TMP_ROOT=$(mktemp -d "${TMP_ROOT}.XXXXXX")
fi
echo "artifact_root=${TMP_ROOT}"

cleanup() {
  local code=$?
  set +e
  if [[ "${KEEP_SERVERS:-0}" != "1" ]]; then
    stop_syncers
    stop_redis
  fi
  if [[ ${code} == 0 && "${KEEP_TMP:-0}" != "1" && "${KEEP_SERVERS:-0}" != "1" ]]; then
    rm -rf "${TMP_ROOT}"
  fi
  exit "${code}"
}
trap cleanup EXIT

stop_syncers() {
  if [[ -n "${FWD_PID}" ]]; then
    kill "${FWD_PID}" >/dev/null 2>&1 || true
    wait "${FWD_PID}" >/dev/null 2>&1 || true
    FWD_PID=""
  fi
  if [[ -n "${REV_PID}" ]]; then
    kill "${REV_PID}" >/dev/null 2>&1 || true
    wait "${REV_PID}" >/dev/null 2>&1 || true
    REV_PID=""
  fi
}

stop_redis() {
  local pid
  for pid in ${REDIS_PIDS[@]+"${REDIS_PIDS[@]}"}; do
    kill "${pid}" 2>/dev/null || true
    wait "${pid}" 2>/dev/null || true
  done
  REDIS_PIDS=()
}

build_binaries() {
  echo "[1/6] building binaries"
  mkdir -p "${TMP_ROOT}/gocache"
  build_test_syncer "${TMP_ROOT}"
  (cd "${ROOT}" && GOCACHE="${TMP_ROOT}/gocache" go build -o "${TMP_ROOT}/bisync_compare" ./tests/bisync/cmd/bisync_compare)
}

run_checkpoint_namespace_tests() {
  echo "[2/6] running bisync checkpoint namespace tests"
  (cd "${ROOT}" && GOCACHE="${TMP_ROOT}/gocache" go test ./syncer -run 'TestResolveBisyncCheckpointNameMigratesSerialSeedToCurrentRunID|TestResolveBisyncCheckpointNameMigratesPipelineSeedToCurrentRunID|TestResolveBisyncCheckpointNameRejectsPlainCheckpointFallback|TestRedisOutputStartPointBisyncReturnsInitialWhenOnlyPlainCheckpointExists' -count=1)
}

write_redis_conf() {
  local dir=$1
  local port=$2
  mkdir -p "${dir}"
  cat > "${dir}/redis.conf" <<EOF
port ${port}
bind 127.0.0.1
protected-mode no
daemonize no
dir ${dir}
pidfile ${dir}/redis.pid
logfile ${dir}/redis.log
save ""
appendonly no
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 3000
cluster-port $(cluster_bus_port "${port}")
EOF
}

wait_for_ping() {
  local port=$1
  local pid=$2
  for _ in $(seq 1 50); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      echo "owned Redis pid ${pid} failed to start on ${port}" >&2
      return 1
    fi
    if [[ "$(redis-cli -p "${port}" info server 2>/dev/null | tr -d '\r' | sed -n 's/^process_id://p')" == "${pid}" ]]; then
      return 0
    fi
    sleep 0.2
  done
  echo "redis on port ${port} did not start" >&2
  return 1
}

wait_for_cluster_ok() {
  local port=$1
  for _ in $(seq 1 100); do
    if redis-cli -p "${port}" cluster info 2>/dev/null | match_regex_quiet '^cluster_state:ok'; then
      return 0
    fi
    sleep 0.2
  done
  echo "cluster on port ${port} did not become ready" >&2
  return 1
}

start_cluster() {
  local prefix=$1
  shift
  local ports=("$@")
  echo "[2/6] starting cluster ${prefix} on ports ${ports[*]}"
  local port pid
  for port in "${ports[@]}"; do
    write_redis_conf "${TMP_ROOT}/${prefix}-${port}" "${port}"
    "${REDIS_SERVER_BIN}" "${TMP_ROOT}/${prefix}-${port}/redis.conf" &
    pid=$!
    REDIS_PIDS+=("${pid}")
    wait_for_ping "${port}" "${pid}"
  done
  redis-cli --cluster create \
    "127.0.0.1:${ports[0]}" \
    "127.0.0.1:${ports[1]}" \
    "127.0.0.1:${ports[2]}" \
    --cluster-replicas 0 \
    --cluster-yes >/dev/null
  wait_for_cluster_ok "${ports[0]}"
}

write_syncer_conf() {
  local name=$1
  local http_port=$2
  local input_addrs=$3
  local output_addrs=$4
  local mode_arg=$5
  local replay_mode
  replay_mode=$(normalize_replay_mode "${mode_arg}")
  local storer_dir="${TMP_ROOT}/${name}-store"
  mkdir -p "${storer_dir}"
  cat > "${TMP_ROOT}/${name}.yaml" <<EOF
server:
  listen: 127.0.0.1:${http_port}
  listenPeer: 127.0.0.1:${http_port}
  gracefullStopTimeout: 1s
  checkRedisTypologyTicker: 2s
input:
  redis:
    addresses: [${input_addrs}]
    type: cluster
  mode: dynamic
  syncFrom: master
channel:
  storer:
    dirPath: ${storer_dir}
    maxSize: 104857600
    logSize: 10485760
  staleCheckpointDuration: 10m
output:
  redis:
    addresses: [${output_addrs}]
    type: cluster
  replay:
    resumeFromBreakPoint: true
    keyExists: replace
    metric: false
    targetDb: -1
    replayTransaction: true
    bisyncEnabled: true
    mode: ${replay_mode}
log:
  level: info
  handler:
    stdout: true
  withCaller: false
  withFunc: false
EOF
}

wait_for_syncer() {
  local port=$1
  for _ in $(seq 1 100); do
    if curl -sf "http://127.0.0.1:${port}/syncer/status" >/dev/null; then
      return 0
    fi
    sleep 0.2
  done
  echo "syncer on http port ${port} did not become ready" >&2
  return 1
}

start_direction() {
  local name=$1
  local direction=$2
  local http_port=$3
  local suffix=$4
  local conf="${TMP_ROOT}/${name}-${direction}"
  if port_is_open "${http_port}"; then
    echo "GunYu HTTP port ${http_port} is occupied" >&2
    return 1
  fi
  "${TMP_ROOT}/redisGunYu" -conf "${conf}.yaml" -cmd sync > "${conf}${suffix}.log" 2>&1 &
  local pid=$!
  if [[ "${direction}" == forward ]]; then FWD_PID=${pid}; else REV_PID=${pid}; fi
  printf '%s\t%s%s\t%s\n' "${pid}" "${direction}" "${suffix}" "${http_port}" >> "${TMP_ROOT}/${name}-processes.tsv"
  record_smoke_syncer_pid "${pid}"
  wait_for_syncer "${http_port}"
  kill -0 "${pid}"
}

wait_for_converge() {
  local left_addrs=$1
  local right_addrs=$2
  local pattern=$3
  for _ in $(seq 1 80); do
    if "${TMP_ROOT}/bisync_compare" --left-addrs "${left_addrs}" --right-addrs "${right_addrs}" --pattern "${pattern}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  "${TMP_ROOT}/bisync_compare" --left-addrs "${left_addrs}" --right-addrs "${right_addrs}" --pattern "${pattern}"
}

redis_cmd() {
  local port=$1
  shift
  redis-cli -c -p "${port}" "$@" >/dev/null
}

left_key() {
  local prefix=$1
  local name=$2
  printf "%s:left:%s{left-cat2}" "${prefix}" "${name}"
}

right_key() {
  local prefix=$1
  local name=$2
  printf "%s:right:%s{right-cat2}" "${prefix}" "${name}"
}

write_phase1() {
  local prefix=$1
  local src_port=$2
  local dst_port=$3

  redis_cmd "${src_port}" set "$(left_key "${prefix}" "string")" "s1"
  redis_cmd "${src_port}" incrby "$(left_key "${prefix}" "ctr")" 2
  redis_cmd "${src_port}" sadd "$(left_key "${prefix}" "set")" red blue
  redis_cmd "${src_port}" set "$(left_key "${prefix}" "gone")" "gone-left"
  redis_cmd "${src_port}" rpush "$(left_key "${prefix}" "txn-list")" a b
  redis_cmd "${src_port}" hset "$(left_key "${prefix}" "txn-hash")" f1 v1
  redis_cmd "${src_port}" incrby "$(left_key "${prefix}" "txn-ctr")" 3

  redis_cmd "${dst_port}" set "$(right_key "${prefix}" "string")" "t1"
  redis_cmd "${dst_port}" incrby "$(right_key "${prefix}" "ctr")" 11
  redis_cmd "${dst_port}" sadd "$(right_key "${prefix}" "set")" east south
  redis_cmd "${dst_port}" set "$(right_key "${prefix}" "gone")" "gone-right"
  redis_cmd "${dst_port}" rpush "$(right_key "${prefix}" "txn-list")" x y
  redis_cmd "${dst_port}" hset "$(right_key "${prefix}" "txn-hash")" g1 w1
  redis_cmd "${dst_port}" incrby "$(right_key "${prefix}" "txn-ctr")" 6
}

write_phase2() {
  local prefix=$1
  local src_port=$2
  local dst_port=$3

  redis_cmd "${src_port}" set "$(left_key "${prefix}" "string")" "s2"
  redis_cmd "${src_port}" incrby "$(left_key "${prefix}" "ctr")" 5
  redis_cmd "${src_port}" sadd "$(left_key "${prefix}" "set")" green
  redis_cmd "${src_port}" del "$(left_key "${prefix}" "gone")"
  redis_cmd "${src_port}" set "$(left_key "${prefix}" "phase2-only")" "late-left"
  redis_cmd "${src_port}" rpush "$(left_key "${prefix}" "txn-list")" c d
  redis_cmd "${src_port}" hset "$(left_key "${prefix}" "txn-hash")" f2 v2
  redis_cmd "${src_port}" incrby "$(left_key "${prefix}" "txn-ctr")" 7

  redis_cmd "${dst_port}" set "$(right_key "${prefix}" "string")" "t2"
  redis_cmd "${dst_port}" incrby "$(right_key "${prefix}" "ctr")" 4
  redis_cmd "${dst_port}" sadd "$(right_key "${prefix}" "set")" west
  redis_cmd "${dst_port}" del "$(right_key "${prefix}" "gone")"
  redis_cmd "${dst_port}" set "$(right_key "${prefix}" "phase2-only")" "late-right"
  redis_cmd "${dst_port}" rpush "$(right_key "${prefix}" "txn-list")" z u
  redis_cmd "${dst_port}" hset "$(right_key "${prefix}" "txn-hash")" g2 w2
  redis_cmd "${dst_port}" incrby "$(right_key "${prefix}" "txn-ctr")" 9
}

write_resume_seed() {
  local prefix=$1
  local src_port=$2
  local dst_port=$3

  redis_cmd "${src_port}" set "$(left_key "${prefix}" "resume-seed")" "warm-left"
  redis_cmd "${dst_port}" set "$(right_key "${prefix}" "resume-seed")" "warm-right"
}

trim_joined_lines() {
  tr '\n' ' ' | sed 's/[[:space:]]*$//'
}

set_state() {
  local port=$1
  local key=$2
  redis-cli -c -p "${port}" --raw smembers "${key}" | sort | trim_joined_lines
}

list_state() {
  local port=$1
  local key=$2
  redis-cli -c -p "${port}" --raw lrange "${key}" 0 -1 | trim_joined_lines
}

hash_state() {
  local port=$1
  local key=$2
  redis-cli -c -p "${port}" --raw hgetall "${key}" | awk 'NR % 2 == 1 { printf "%s=", $0; next } { printf "%s\n", $0 }' | sort | paste -sd'|' -
}

expect_eq() {
  local actual=$1
  local expected=$2
  local label=$3
  if [[ "${actual}" != "${expected}" ]]; then
    echo "assertion failed for ${label}: got=[${actual}] want=[${expected}]" >&2
    exit 1
  fi
}

expect_absent() {
  local actual=$1
  local label=$2
  if [[ "${actual}" != "0" ]]; then
    echo "assertion failed for ${label}: key should be absent, got exists=${actual}" >&2
    exit 1
  fi
}

assert_expected_state() {
  local port=$1
  local prefix=$2

  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(left_key "${prefix}" "string")")" "s2" "$(left_key "${prefix}" "string")"
  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(left_key "${prefix}" "ctr")")" "7" "$(left_key "${prefix}" "ctr")"
  expect_eq "$(set_state "${port}" "$(left_key "${prefix}" "set")")" "blue green red" "$(left_key "${prefix}" "set")"
  expect_eq "$(list_state "${port}" "$(left_key "${prefix}" "txn-list")")" "a b c d" "$(left_key "${prefix}" "txn-list")"
  expect_eq "$(hash_state "${port}" "$(left_key "${prefix}" "txn-hash")")" "f1=v1|f2=v2" "$(left_key "${prefix}" "txn-hash")"
  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(left_key "${prefix}" "txn-ctr")")" "10" "$(left_key "${prefix}" "txn-ctr")"
  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(left_key "${prefix}" "phase2-only")")" "late-left" "$(left_key "${prefix}" "phase2-only")"
  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(left_key "${prefix}" "resume-seed")")" "warm-left" "$(left_key "${prefix}" "resume-seed")"
  expect_absent "$(redis-cli -c -p "${port}" --raw exists "$(left_key "${prefix}" "gone")")" "$(left_key "${prefix}" "gone")"

  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(right_key "${prefix}" "string")")" "t2" "$(right_key "${prefix}" "string")"
  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(right_key "${prefix}" "ctr")")" "15" "$(right_key "${prefix}" "ctr")"
  expect_eq "$(set_state "${port}" "$(right_key "${prefix}" "set")")" "east south west" "$(right_key "${prefix}" "set")"
  expect_eq "$(list_state "${port}" "$(right_key "${prefix}" "txn-list")")" "x y z u" "$(right_key "${prefix}" "txn-list")"
  expect_eq "$(hash_state "${port}" "$(right_key "${prefix}" "txn-hash")")" "g1=w1|g2=w2" "$(right_key "${prefix}" "txn-hash")"
  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(right_key "${prefix}" "txn-ctr")")" "15" "$(right_key "${prefix}" "txn-ctr")"
  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(right_key "${prefix}" "phase2-only")")" "late-right" "$(right_key "${prefix}" "phase2-only")"
  expect_eq "$(redis-cli -c -p "${port}" --raw get "$(right_key "${prefix}" "resume-seed")")" "warm-right" "$(right_key "${prefix}" "resume-seed")"
  expect_absent "$(redis-cli -c -p "${port}" --raw exists "$(right_key "${prefix}" "gone")")" "$(right_key "${prefix}" "gone")"
}

cluster_scan_count() {
  local pattern=$1
  shift
  local port
  for port in "$@"; do
    redis-cli -p "${port}" --scan --pattern "${pattern}" || return 1
  done | sort -u | sed '/^$/d' | wc -l | tr -d ' '
}

assert_sync_metadata() {
  local latest_count=$1
  local commit_count=$2
  local frontier_count=$3
  if [[ "${latest_count}" -le 0 ]]; then
    echo "expected latest checkpoint keys in sync mode" >&2
    exit 1
  fi
  if [[ "${commit_count}" != "0" ]]; then
    echo "expected no commit journal keys in sync mode, got ${commit_count}" >&2
    exit 1
  fi
  if [[ "${frontier_count}" != "0" ]]; then
    echo "expected no frontier keys in sync mode, got ${frontier_count}" >&2
    exit 1
  fi
}

assert_frontier_metadata() {
  local latest_count=$1
  local commit_count=$2
  local frontier_count=$3
  if [[ "${frontier_count}" -le 0 ]]; then
    echo "expected frontier keys in frontier mode" >&2
    exit 1
  fi
  if [[ "${latest_count}" != "0" ]]; then
    echo "expected no latest checkpoint keys in frontier mode, got ${latest_count}" >&2
    exit 1
  fi
  if [[ "${commit_count}" != "0" ]]; then
    echo "expected no residual commit journal keys after settled frontier replay, got ${commit_count}" >&2
    exit 1
  fi
}

wait_for_bisync_metadata() {
  local mode_arg=$1
  local replay_mode
  replay_mode=$(normalize_replay_mode "${mode_arg}")
  shift
  local ports=("$@")
  local latest_count
  local commit_count
  local frontier_count

  for _ in $(seq 1 40); do
    latest_count=$(cluster_scan_count 'redis-gunyu-bisync:*:latest:*' "${ports[@]}") || return 1
    commit_count=$(cluster_scan_count 'redis-gunyu-bisync:*:commit:*' "${ports[@]}") || return 1
    frontier_count=$(cluster_scan_count '*:frontier' "${ports[@]}") || return 1

    if replay_mode_uses_frontier "${replay_mode}"; then
      if [[ "${frontier_count}" -gt 0 && "${latest_count}" == "0" && "${commit_count}" == "0" ]]; then
        echo "${latest_count} ${commit_count} ${frontier_count}"
        return 0
      fi
    else
      if [[ "${latest_count}" -gt 0 && "${commit_count}" == "0" && "${frontier_count}" == "0" ]]; then
        echo "${latest_count} ${commit_count} ${frontier_count}"
        return 0
      fi
    fi
    sleep 1
  done

  echo "${latest_count:-0} ${commit_count:-0} ${frontier_count:-0}"
  return 1
}

business_shard() {
  local key=$1 port
  shift
  for port in "$@"; do
    # Deliberately omit -c. Only the owner can return 1 for this known key.
    if [[ "$(redis-cli --raw -p "${port}" exists "${key}")" == 1 ]]; then
      echo "${port}"
      return 0
    fi
  done
  echo "no source shard owns existing key ${key}" >&2
  return 1
}

sync_stats() {
  redis-cli --raw -p "$1" info stats | tr -d '\r' | awk -F: '
    $1=="sync_full" {full=$2}
    $1=="sync_partial_ok" {partial=$2}
    END {
      if (full !~ /^[0-9]+$/ || partial !~ /^[0-9]+$/) exit 1
      print full, partial
    }'
}

assert_partial_resume() {
  local port=$1 before=$2 log_file=$3
  local full_before partial_before full_after partial_after
  read -r full_before partial_before <<< "${before}"
  read -r full_after partial_after < <(sync_stats "${port}")
  expect_eq "${full_after}" "${full_before}" "full resyncs on business shard ${port}"
  if (( partial_after <= partial_before )) || ! match_regex_quiet "RedisInput\(127[.]0[.]0[.]1:${port}\).*reply\(\{[^ ]+ [1-9][0-9]*\}\), rdb\(0\)" "${log_file}"; then
    echo "missing partial resync on ${port}: partial_ok=${partial_before}->${partial_after}, log=${log_file}" >&2
    return 1
  fi
  echo "business_shard=${port} sync_full=${full_after} sync_partial_ok=${partial_before}->${partial_after}"
}

wait_for_value() {
  local port=$1 key=$2 expected=$3 actual
  for _ in $(seq 1 160); do
    actual=$(redis-cli -c --raw -p "${port}" get "${key}")
    if [[ "${actual}" == "${expected}" ]]; then return 0; fi
    sleep 0.25
  done
  expect_eq "${actual}" "${expected}" "${port}/${key}"
}

run_rolling_crash() {
  local mode=$1 direction=$2 http=$3 prefix=$4 stopped_src=$5 live_src=$6
  local stopped_pid live_pid held_list live_list status=0 port stopped_before live_before held_events live_events
  if [[ "${direction}" == forward ]]; then
    stopped_pid=${FWD_PID}
    live_pid=${REV_PID}
    held_list=$(left_key "${prefix}" rolling-forward)
    live_list=$(right_key "${prefix}" rolling-forward)
  else
    stopped_pid=${REV_PID}
    live_pid=${FWD_PID}
    held_list=$(right_key "${prefix}" rolling-reverse)
    live_list=$(left_key "${prefix}" rolling-reverse)
  fi
  local evidence="${TMP_ROOT}/${mode}-rolling-${direction}.txt"
  stopped_before=$(sync_stats "${stopped_src}")
  live_before=$(sync_stats "${live_src}")
  printf 'direction=%s stopped_pid=%s live_pid=%s stopped_src=%s live_src=%s\n' \
    "${direction}" "${stopped_pid}" "${live_pid}" "${stopped_src}" "${live_src}" > "${evidence}"
  kill -KILL "${stopped_pid}"
  wait "${stopped_pid}" || status=$?
  expect_eq "${status}" 137 "${direction} exited on SIGKILL"
  if [[ "${direction}" == forward ]]; then FWD_PID=""; else REV_PID=""; fi

  # These keys use different hash tags. Each marker follows the list on its
  # own slot, so observing the marker also orders the mirror-suppression check.
  expect_eq "$(redis-cli -e -c -p "${stopped_src}" rpush "${held_list}" offline-1 offline-2)" 2 'queued events'
  redis_cmd "${stopped_src}" set "${held_list}:barrier" outbound
  expect_eq "$(redis-cli -e -c -p "${live_src}" rpush "${live_list}" live-1 live-2)" 2 'live events'
  redis_cmd "${live_src}" set "${live_list}:barrier" outbound
  wait_for_value "${stopped_src}" "${live_list}:barrier" outbound
  expect_eq "$(list_state "${stopped_src}" "${live_list}")" 'live-1 live-2' 'surviving direction delivers during outage'
  expect_absent "$(redis-cli -e -c -p "${live_src}" exists "${held_list}" "${held_list}:barrier")" 'stopped direction stays offline'
  echo 'offline: live-1 live-2 delivered, queued list and marker absent on peer' >> "${evidence}"

  # The returning process must consume the mirrored live list before it can
  # forward this marker. The opposite marker fences the queued list on return.
  redis_cmd "${stopped_src}" set "${live_list}:barrier" round-trip
  start_direction "${mode}" "${direction}" "${http}" .rolling
  wait_for_value "${live_src}" "${live_list}:barrier" round-trip
  wait_for_value "${live_src}" "${held_list}:barrier" outbound
  redis_cmd "${live_src}" set "${held_list}:barrier" round-trip
  wait_for_value "${stopped_src}" "${held_list}:barrier" round-trip
  for port in "${stopped_src}" "${live_src}"; do
    held_events=$(list_state "${port}" "${held_list}")
    live_events=$(list_state "${port}" "${live_list}")
    printf 'port=%s queued=[%s] live=[%s]\n' "${port}" "${held_events}" "${live_events}" >> "${evidence}"
    expect_eq "${held_events}" 'offline-1 offline-2' 'queued list after round trip'
    expect_eq "${live_events}" 'live-1 live-2' 'live list after round trip'
  done
  assert_partial_resume "${stopped_src}" "${stopped_before}" "${TMP_ROOT}/${mode}-${direction}.rolling.log" >> "${evidence}"
  kill -0 "${live_pid}"
  expect_eq "$(sync_stats "${live_src}")" "${live_before}" 'PSYNC counters on surviving direction'
  echo "PASS live_shard=${live_src} sync_counts_unchanged=${live_before}" >> "${evidence}"
}

# Read the persisted recovery record for the source's business shard on its target.
# These samples are taken with the direction stopped or after its journals settle.
business_checkpoint() {
  local src=$1 target=$2 mode=$3 id ns key keys port offset best=0
  id=$(redis-cli -e --raw -p "${src}" info replication | tr -d '\r' | sed -n 's/^master_replid://p')
  [[ "${id}" =~ ^[[:xdigit:]]{40}$ ]] || { echo "missing source RunID on ${src}" >&2; return 1; }
  ns=$(redis-cli -e -c --raw -p "${target}" hget redis-gunyu-checkpoint-hash "${id}")
  [[ "${ns}" == redis-gunyu-checkpoint-bisync:* ]] || { echo "missing bisync namespace for ${id}" >&2; return 1; }
  expect_eq "$(redis-cli -e -c --raw -p "${target}" hget "${ns}" bisync_mode)" "${mode}" "checkpoint mode for ${ns}"
  if [[ "${mode}" == sync ]]; then
    keys=$(for port in "${target}" "$((target + 1))" "$((target + 2))"; do
      redis-cli -e --raw -p "${port}" --scan --pattern "redis-gunyu-bisync:${ns}:latest:*" || exit 1
    done) || return 1
  else
    keys="${ns}:frontier"
  fi
  while IFS= read -r key; do
    [[ -n "${key}" ]] || continue
    expect_eq "$(redis-cli -e -c --raw -p "${target}" hget "${key}" run_id)" "${id}" "recovery history for ${key}"
    offset=$(redis-cli -e -c --raw -p "${target}" hget "${key}" end_offset)
    [[ "${offset}" =~ ^[0-9]+$ ]] || { echo "invalid offset on ${key}: ${offset}" >&2; return 1; }
    if ((offset > best)); then best=${offset}; fi
  done <<< "${keys}"
  ((best > 0)) || { echo "no ${mode} recovery position for ${id}" >&2; return 1; }
  echo "${id} ${ns} ${best}"
}

check_restart_point() {
  local src=$1 stats=$2 log=$3 snapshot=$4 id ns offset first
  read -r id ns offset <<< "${snapshot}"
  first=$(awk -v channel="[RedisOutput(127.0.0.1:${src})]" 'index($0,channel) && /send (aof|rdb) :/ {print; exit}' "${log}")
  [[ "${first}" == *"send aof : runId(${id}), offset(${offset}),"* ]] || {
    echo "expected first AOF at ${snapshot}, observed ${first:-none}" >&2; return 1;
  }
  assert_partial_resume "${src}" "${stats}" "${log}"
}

append_event() {
  local port=$1 key=$2 event=$3 length=$4
  expect_eq "$(redis-cli -e -c --raw -p "${port}" rpush "${key}" "${event}")" "${length}" "origin ${key} after ${event}"
  expect_eq "$(redis-cli -e -c --raw -p "${port}" incr "${key}:count")" "${length}" "origin ${key}:count"
}

run_disjoint_restart() {
  local mode=$1 prefix=$2 left=$3 right=$4 src=$5 dst=$6 fwd_http=$7 rev_http=$8
  local left_key right_key fwd_before rev_before rev_stopped fwd_final rev_final port
  local fwd_stats rev_stats
  left_key=$(left_key "${prefix}" disjoint)
  right_key=$(right_key "${prefix}" disjoint)
  stop_syncers
  fwd_before=$(business_checkpoint "${left}" "${dst}" "${mode}")
  rev_before=$(business_checkpoint "${right}" "${src}" "${mode}")
  fwd_stats=$(sync_stats "${left}")
  rev_stats=$(sync_stats "${right}")
  printf 'both-offline forward=[%s] reverse=[%s]\n' "${fwd_before}" "${rev_before}"
  append_event "${left}" "${left_key}" both-offline 1
  append_event "${right}" "${right_key}" both-offline 1
  expect_absent "$(redis-cli -e -c -p "${right}" exists "${left_key}" "${left_key}:count")" 'left writes while both offline'
  expect_absent "$(redis-cli -e -c -p "${left}" exists "${right_key}" "${right_key}:count")" 'right writes while both offline'

  start_direction "${mode}" reverse "${rev_http}" .reverse-only
  wait_for_value "${left}" "${right_key}:count" 1
  check_restart_point "${right}" "${rev_stats}" "${TMP_ROOT}/${mode}-reverse.reverse-only.log" "${rev_before}"
  append_event "${right}" "${right_key}" reverse-only 2
  append_event "${left}" "${left_key}" reverse-only 2
  wait_for_value "${left}" "${right_key}:count" 2
  expect_eq "$(list_state "${left}" "${right_key}")" 'both-offline reverse-only' 'reverse-only delivery'
  expect_absent "$(redis-cli -e -c -p "${right}" exists "${left_key}" "${left_key}:count")" 'forward still offline'
  expect_eq "$(business_checkpoint "${left}" "${dst}" "${mode}")" "${fwd_before}" 'stopped forward checkpoint'
  expect_eq "$(sync_stats "${left}")" "${fwd_stats}" 'stopped forward source sessions'
  echo "reverse-only right->left=[both-offline reverse-only] left->right=[]"
  wait_for_bisync_metadata "${mode}" "${src}" "$((src + 1))" "$((src + 2))"
  stop_syncers
  rev_stopped=$(business_checkpoint "${right}" "${src}" "${mode}")
  rev_stats=$(sync_stats "${right}")
  printf 'reverse-stopped reverse=[%s]\n' "${rev_stopped}"
  [[ "${rev_stopped% *}" == "${rev_before% *}" ]] && (( ${rev_stopped##* } > ${rev_before##* } )) || {
    echo "reverse checkpoint did not advance in original history" >&2; return 1;
  }

  start_direction "${mode}" forward "${fwd_http}" .forward-only
  wait_for_value "${right}" "${left_key}:count" 2
  check_restart_point "${left}" "${fwd_stats}" "${TMP_ROOT}/${mode}-forward.forward-only.log" "${fwd_before}"
  append_event "${left}" "${left_key}" forward-only 3
  append_event "${right}" "${right_key}" forward-only 3
  wait_for_value "${right}" "${left_key}:count" 3
  expect_eq "$(list_state "${right}" "${left_key}")" 'both-offline reverse-only forward-only' 'forward-only delivery'
  expect_eq "$(list_state "${left}" "${right_key}")" 'both-offline reverse-only' 'reverse remains offline'
  expect_eq "$(redis-cli -e -c --raw -p "${left}" get "${right_key}:count")" 2 'reverse pending counter'
  expect_eq "$(business_checkpoint "${right}" "${src}" "${mode}")" "${rev_stopped}" 'stopped reverse checkpoint'
  expect_eq "$(sync_stats "${right}")" "${rev_stats}" 'stopped reverse source sessions'

  echo "forward-only left->right=[both-offline reverse-only forward-only] right->left=[both-offline reverse-only]"
  start_direction "${mode}" reverse "${rev_http}" .both-again
  wait_for_value "${left}" "${right_key}:count" 3
  check_restart_point "${right}" "${rev_stats}" "${TMP_ROOT}/${mode}-reverse.both-again.log" "${rev_stopped}"
  # Each local marker follows the peer's mirrored writes on the same slot.
  redis_cmd "${left}" set "${right_key}:barrier" left-after-reverse
  redis_cmd "${right}" set "${left_key}:barrier" right-after-forward
  wait_for_value "${right}" "${right_key}:barrier" left-after-reverse
  wait_for_value "${left}" "${left_key}:barrier" right-after-forward
  local key
  for port in "${left}" "${right}"; do
    for key in "${left_key}" "${right_key}"; do
      expect_eq "$(list_state "${port}" "${key}")" 'both-offline reverse-only forward-only' "final ${port}/${key}"
      expect_eq "$(redis-cli -e -c --raw -p "${port}" get "${key}:count")" 3 "final ${port}/${key}:count"
    done
  done
  for port in "${src}" "${dst}"; do
    wait_for_bisync_metadata "${mode}" "${port}" "$((port + 1))" "$((port + 2))"
  done
  fwd_final=$(business_checkpoint "${left}" "${dst}" "${mode}")
  rev_final=$(business_checkpoint "${right}" "${src}" "${mode}")
  printf 'both-restored forward=[%s] reverse=[%s]\n' "${fwd_final}" "${rev_final}"
  [[ "${fwd_before% *}" == "${fwd_final% *}" && "${rev_stopped% *}" == "${rev_final% *}" ]] &&
    (( ${fwd_final##* } > ${fwd_before##* } && ${rev_final##* } > ${rev_stopped##* } )) || {
      echo "expected both directions to advance in original history" >&2; return 1;
    }
  echo "H19-PASS mode=${mode} counter=3 events=both-offline,reverse-only,forward-only"
}

run_scenario() {
  local mode=$1
  local mode_arg=$2
  local replay_mode
  replay_mode=$(normalize_replay_mode "${mode_arg}")
  local src_base=$3
  local dst_base=$4
  local fwd_http_port=$5
  local rev_http_port=$6
  local prefix="${TEST_PREFIX}:${mode}"
  local src_ports=("${src_base}" "$((src_base + 1))" "$((src_base + 2))")
  local dst_ports=("${dst_base}" "$((dst_base + 1))" "$((dst_base + 2))")
  local src_csv
  local dst_csv
  local base metadata_counts latest_count commit_count frontier_count
  local left_shard right_shard left_stats right_stats

  src_csv=$(printf "127.0.0.1:%s,127.0.0.1:%s,127.0.0.1:%s" "${src_ports[0]}" "${src_ports[1]}" "${src_ports[2]}")
  dst_csv=$(printf "127.0.0.1:%s,127.0.0.1:%s,127.0.0.1:%s" "${dst_ports[0]}" "${dst_ports[1]}" "${dst_ports[2]}")

  echo "[3/6] scenario ${mode}: start clusters and syncers"
  start_cluster "${mode}-src" "${src_ports[@]}"
  start_cluster "${mode}-dst" "${dst_ports[@]}"
  write_syncer_conf "${mode}-forward" "${fwd_http_port}" "${src_csv}" "${dst_csv}" "${mode_arg}"
  write_syncer_conf "${mode}-reverse" "${rev_http_port}" "${dst_csv}" "${src_csv}" "${mode_arg}"
  start_direction "${mode}" forward "${fwd_http_port}" .initial
  start_direction "${mode}" reverse "${rev_http_port}" .initial
  sleep 2

  echo "[4/6] scenario ${mode}: phase1 writes and first convergence"
  write_phase1 "${prefix}" "${src_ports[0]}" "${dst_ports[0]}"
  wait_for_converge "${src_csv}" "${dst_csv}" "${prefix}:*"
  write_resume_seed "${prefix}" "${src_ports[0]}" "${dst_ports[0]}"
  wait_for_converge "${src_csv}" "${dst_csv}" "${prefix}:*"
  if [[ "${HALT_AFTER_PHASE1:-0}" == "1" ]]; then
    echo "halted after phase1 for inspection"
    echo "prefix=${prefix}"
    echo "forward_log=${TMP_ROOT}/${mode}-forward.initial.log"
    echo "reverse_log=${TMP_ROOT}/${mode}-reverse.initial.log"
    exit 0
  fi

  echo "[5/6] scenario ${mode}: stop syncers, write while offline, restart and recover"
  stop_syncers
  left_shard=$(business_shard "$(left_key "${prefix}" ctr)" "${src_ports[@]}")
  right_shard=$(business_shard "$(right_key "${prefix}" ctr)" "${dst_ports[@]}")
  left_stats=$(sync_stats "${left_shard}")
  right_stats=$(sync_stats "${right_shard}")
  write_phase2 "${prefix}" "${src_ports[0]}" "${dst_ports[0]}"
  expect_eq "$(list_state "${dst_base}" "$(left_key "${prefix}" txn-list)")" 'a b' 'right while both directions are offline'
  expect_eq "$(list_state "${src_base}" "$(right_key "${prefix}" txn-list)")" 'x y' 'left while both directions are offline'

  start_direction "${mode}" forward "${fwd_http_port}" ''
  # txn-ctr is the last phase2 write on the left source's business slot.
  wait_for_value "${dst_base}" "$(left_key "${prefix}" txn-ctr)" 10
  expect_eq "$(list_state "${dst_base}" "$(left_key "${prefix}" txn-list)")" 'a b c d' 'forward catch-up'
  expect_eq "$(list_state "${src_base}" "$(right_key "${prefix}" txn-list)")" 'x y' 'reverse remains offline'
  expect_eq "$(redis-cli -c --raw -p "${src_base}" get "$(right_key "${prefix}" txn-ctr)")" 6 'reverse counter remains at phase1'
  assert_partial_resume "${left_shard}" "${left_stats}" "${TMP_ROOT}/${mode}-forward.log"

  start_direction "${mode}" reverse "${rev_http_port}" ''
  wait_for_value "${src_base}" "$(right_key "${prefix}" txn-ctr)" 15
  assert_partial_resume "${right_shard}" "${right_stats}" "${TMP_ROOT}/${mode}-reverse.log"
  # The returning direction must consume each mirror before it can relay
  # the next local write on that same slot. A duplicate INCR/RPUSH is then
  # visible to the exact-value checks on the original side.
  redis_cmd "${dst_base}" set "$(left_key "${prefix}" return-barrier)" right-after-forward
  redis_cmd "${src_base}" set "$(right_key "${prefix}" return-barrier)" left-after-reverse
  wait_for_value "${src_base}" "$(left_key "${prefix}" return-barrier)" right-after-forward
  wait_for_value "${dst_base}" "$(right_key "${prefix}" return-barrier)" left-after-reverse
  wait_for_converge "${src_csv}" "${dst_csv}" "${prefix}:*"
  "${TMP_ROOT}/bisync_compare" --left-addrs "${src_csv}" --right-addrs "${dst_csv}" --pattern "${prefix}:*"

  assert_expected_state "${src_ports[0]}" "${prefix}"
  assert_expected_state "${dst_ports[0]}" "${prefix}"

  echo "[6/6] scenario ${mode}: summary"
  echo "prefix=${prefix}"
  echo "mode=${replay_mode}"
  for base in "${src_base}" "${dst_base}"; do
    metadata_counts=$(wait_for_bisync_metadata "${mode_arg}" "${base}" "$((base + 1))" "$((base + 2))") || {
      echo "bisync metadata did not settle for ${mode} cluster ${base}: ${metadata_counts}" >&2
      return 1
    }
    read -r latest_count commit_count frontier_count <<< "${metadata_counts}"
    if replay_mode_uses_frontier "${replay_mode}"; then
      assert_frontier_metadata "${latest_count}" "${commit_count}" "${frontier_count}"
    else
      assert_sync_metadata "${latest_count}" "${commit_count}" "${frontier_count}"
    fi
    echo "cluster=${base} latest_keys=${latest_count} commit_keys=${commit_count} frontier_keys=${frontier_count}"
  done
  echo "forward_log=${TMP_ROOT}/${mode}-forward.log"
  echo "reverse_log=${TMP_ROOT}/${mode}-reverse.log"

  run_rolling_crash "${mode}" forward "${fwd_http_port}" "${prefix}" "${left_shard}" "${right_shard}"
  run_rolling_crash "${mode}" reverse "${rev_http_port}" "${prefix}" "${right_shard}" "${left_shard}"
  for base in "${src_base}" "${dst_base}"; do
    metadata_counts=$(wait_for_bisync_metadata "${mode_arg}" "${base}" "$((base + 1))" "$((base + 2))")
    echo "after_rolling_restart cluster=${base} latest_commit_frontier=${metadata_counts}"
  done
  "${TMP_ROOT}/bisync_compare" --left-addrs "${src_csv}" --right-addrs "${dst_csv}" --pattern "${prefix}:*"
  run_disjoint_restart "${mode}" "${prefix}" "${left_shard}" "${right_shard}" "${src_base}" "${dst_base}" "${fwd_http_port}" "${rev_http_port}" \
    > "${TMP_ROOT}/${mode}-disjoint-restart.txt"
  echo "H19 passed (${mode})"
  stop_syncers
  stop_redis
}

build_binaries
run_checkpoint_namespace_tests
case ",${SCENARIOS}," in
  *",sync,"*)
    run_scenario sync sync "${SERIAL_SRC_BASE}" "${SERIAL_DST_BASE}" "${SERIAL_FWD_HTTP_PORT}" "${SERIAL_REV_HTTP_PORT}"
    ;;
esac
case ",${SCENARIOS}," in
  *",pipeline,"*)
    run_scenario pipeline pipeline "${ORDERED_SRC_BASE}" "${ORDERED_DST_BASE}" "${ORDERED_FWD_HTTP_PORT}" "${ORDERED_REV_HTTP_PORT}"
    ;;
esac
case ",${SCENARIOS}," in
  *",parallel,"*)
    run_scenario parallel parallel "${PIPELINE_SRC_BASE}" "${PIPELINE_DST_BASE}" "${PIPELINE_FWD_HTTP_PORT}" "${PIPELINE_REV_HTTP_PORT}"
    ;;
esac
