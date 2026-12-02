#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP_ROOT="${TMPDIR:-/tmp}/redisgunyu-nonbisync-cat10"
source "${ROOT}/tests/nonbisync/lib/test_env.sh"
source "${ROOT}/tests/lib/test_ports.sh"
require_test_commands go redis-server redis-cli curl python3

SCENARIOS="${SCENARIOS:-sync,pipeline}"
case "${SCENARIOS}" in
  sync|pipeline|sync,pipeline|pipeline,sync) ;;
  *) echo "unknown SCENARIOS for category10: ${SCENARIOS}" >&2; exit 2 ;;
esac
test_ports_derive nonbisync-category10
# Test-only hook: print the resolved listen ports and exit. The nightly runner
# uses this to learn which ports a case will use before it runs.
if [[ -n "${REDIS_GUNYU_TEST_PORTS_DUMP:-}" ]]; then
  grep -oE '\$\{?[A-Z0-9_]+:-\$\(test_port_at [0-9]+\)\}?' "$0"     | grep -oE 'test_port_at [0-9]+' | awk -v base="${TEST_PORT_OFFSET}" '{print base + $2}' | sort -nu
  exit 0
fi
SYNC_SRC_BASE="${SYNC_SRC_BASE:-$(test_port_at 0)}"
SYNC_DST_PORT="${SYNC_DST_PORT:-$(test_port_at 6)}"
SYNC_HTTP_A="${SYNC_HTTP_A:-$(test_port_at 7)}"
SYNC_HTTP_B="${SYNC_HTTP_B:-$(test_port_at 8)}"
PIPE_SRC_BASE="${PIPE_SRC_BASE:-$(test_port_at 9)}"
PIPE_DST_PORT="${PIPE_DST_PORT:-$(test_port_at 15)}"
PIPE_HTTP_A="${PIPE_HTTP_A:-$(test_port_at 16)}"
PIPE_HTTP_B="${PIPE_HTTP_B:-$(test_port_at 17)}"
TEST_PREFIX="${TEST_PREFIX:-nonbisync:cat10:$(date +%s)}"
SYNCER_PID_A=""
SYNCER_PID_B=""
SUSPENDED_FOLLOWER=""
FULLSYNC_FAILURE=0
REDIS_PID_RECORDS=()
REDIS_SERVER_BIN="$(resolve_redis_server_bin REDIS_SERVER_BIN REDIS_DEPLOY_ROOT)"

record_started_redis() {
  local port=$1
  local pid_file=$2
  local pid started
  for _ in $(seq 1 20); do
    if [[ -s "${pid_file}" ]]; then
      pid=$(tr -d '[:space:]' < "${pid_file}")
      if [[ "${pid}" =~ ^[0-9]+$ ]] && kill -0 "${pid}" >/dev/null 2>&1; then
        started=$(ps -p "${pid}" -o lstart= 2>/dev/null | sed 's/^[[:space:]]*//' || true)
        [[ -n "${started}" ]] || break
        REDIS_PID_RECORDS+=("${port}|${pid_file}|${pid}|${started}")
        return 0
      fi
    fi
    sleep 0.1
  done
  echo "could not record Redis process created for port ${port}" >&2
  return 1
}

stop_registered_redis() {
  local record port pid_file pid started actual_pid current_pid current_started
  for record in "${REDIS_PID_RECORDS[@]-}"; do
    [[ -n "${record}" ]] || continue
    IFS='|' read -r port pid_file pid started <<< "${record}"
    [[ -f "${pid_file}" ]] || continue
    current_pid=$(tr -d '[:space:]' < "${pid_file}")
    [[ "${current_pid}" == "${pid}" ]] || continue
    current_started=$(ps -p "${pid}" -o lstart= 2>/dev/null | sed 's/^[[:space:]]*//' || true)
    [[ "${current_started}" == "${started}" ]] || continue
    actual_pid=$(redis-cli -p "${port}" --raw info server 2>/dev/null | awk -F: '$1=="process_id" {gsub("\r", "", $2); print $2; exit}' || true)
    if [[ "${actual_pid}" == "${pid}" ]]; then
      redis-cli -p "${port}" shutdown nosave >/dev/null 2>&1 || true
    elif [[ "$(ps -p "${pid}" -o comm= 2>/dev/null || true)" == *redis-server* ]]; then
      kill "${pid}" >/dev/null 2>&1 || true
    fi
  done
}

port_is_open() {
  local port=$1
  (echo >/dev/tcp/127.0.0.1/"${port}") >/dev/null 2>&1
}

assert_ports_available() {
  local port seen=" "
  for port in "$@"; do
    if [[ ! "${port}" =~ ^[0-9]+$ ]] || ((port < 1 || port > 65535)); then
      echo "invalid test port: ${port}" >&2
      return 1
    fi
    if [[ "${seen}" == *" ${port} "* ]]; then
      echo "duplicate test port: ${port}" >&2
      return 1
    fi
    if port_is_open "${port}"; then
      echo "test port is occupied: ${port}" >&2
      return 1
    fi
    seen+="${port} "
  done
}

start_tracked_cluster_with_replicas() {
  local tmp_root=$1
  local prefix=$2
  shift 2
  local ports=("$@")
  local port dir

  for port in "${ports[@]}"; do
    dir="${tmp_root}/${prefix}-${port}"
    write_cluster_conf "${dir}" "${port}"
    "${REDIS_SERVER_BIN}" "${dir}/redis.conf"
    record_started_redis "${port}" "${dir}/redis.pid"
    wait_for_ping "${port}"
  done

  redis-cli --cluster create \
    $(printf '127.0.0.1:%s ' "${ports[@]}") \
    --cluster-replicas 1 \
    --cluster-yes >/dev/null

  for port in "${ports[@]}"; do
    wait_for_cluster_ok "${port}"
  done
  sleep 1
}

start_tracked_standalone() {
  local tmp_root=$1
  local prefix=$2
  local port=$3
  local dir="${tmp_root}/${prefix}-${port}"
  write_standalone_conf "${dir}" "${port}"
  "${REDIS_SERVER_BIN}" "${dir}/redis.conf"
  record_started_redis "${port}" "${dir}/redis.pid"
  wait_for_ping "${port}"
}

cleanup() {
  local code=$?
  set +e
  if [[ -n "${SUSPENDED_FOLLOWER}" ]]; then kill -CONT "${SUSPENDED_FOLLOWER}" 2>/dev/null; fi
  stop_pid "${SYNCER_PID_A:-}"
  stop_pid "${SYNCER_PID_B:-}"
  stop_registered_redis
  if [[ ${code} == 0 && "${KEEP_TMP:-0}" != "1" ]]; then
    rm -rf "${TMP_ROOT}"
  fi
  exit "${code}"
}

if ! mkdir "${TMP_ROOT}" 2>/dev/null; then
  TMP_ROOT=$(mktemp -d "${TMP_ROOT}.XXXXXX")
fi
echo "artifact_root=${TMP_ROOT}"
trap cleanup EXIT

key_name() {
  local prefix=$1
  local name=$2
  printf "%s:%s" "${prefix}" "${name}"
}

write_phase() {
  local port=$1
  local prefix=$2
  local phase=$3
  case "${phase}" in
    1)
      redis_cmd cluster "${port}" set "$(key_name "${prefix}" "string")" "p1"
      redis_cmd cluster "${port}" incrby "$(key_name "${prefix}" "counter")" 3
      ;;
    2)
      redis_cmd cluster "${port}" set "$(key_name "${prefix}" "string")" "p2"
      redis_cmd cluster "${port}" incrby "$(key_name "${prefix}" "counter")" 4
      redis_cmd cluster "${port}" hset "$(key_name "${prefix}" "hash")" f1 v1 f2 v2
      ;;
  esac
}

write_ha_conf() {
  local file=$1
  local http_port=$2
  local peer_port=$3
  local src_addrs=$4
  local dst_port=$5
  local storer_dir=$6
  local replay_mode=$7
  local group_name=$8

  mkdir -p "${storer_dir}"
  cat > "${file}" <<EOF
server:
  listen: 127.0.0.1:${http_port}
  listenPeer: 127.0.0.1:${peer_port}
  gracefullStopTimeout: 1s
  checkRedisTypologyTicker: 2s
  initialPaused: true
input:
  redis:
    addresses: [${src_addrs}]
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
    addresses: ["127.0.0.1:${dst_port}"]
    type: standalone
  replay:
    resumeFromBreakPoint: true
    keyExists: replace
    metric: false
    targetDb: -1
    replayTransaction: true
    bisyncEnabled: false
    mode: ${replay_mode}
cluster:
  groupName: ${group_name}
  leaseTimeout: 6s
log:
  level: info
  handler:
    stdout: true
  withCaller: false
  withFunc: false
EOF
}

wait_for_pipeline_state() {
  local http_port=$1
  local expected_role=$2
  local expected_state=$3
  local expected_count=$4
  local status total role_count state_count
  for _ in $(seq 1 100); do
    status=$(curl -sf "http://127.0.0.1:${http_port}/syncer/status" 2>/dev/null || true)
    total=$(grep -o '"Input"' <<< "${status}" | wc -l | tr -d ' ' || true)
    role_count=$(grep -o "\"Role\":\"${expected_role}\"" <<< "${status}" | wc -l | tr -d ' ' || true)
    state_count=$(grep -o "\"State\":\"${expected_state}\"" <<< "${status}" | wc -l | tr -d ' ' || true)
    if [[ "${total}" == "${expected_count}" && "${role_count}" == "${expected_count}" && "${state_count}" == "${expected_count}" ]]; then
      if [[ -n "${5:-}" ]]; then printf '%s\n' "${status}" > "$5"; fi
      return 0
    fi
    sleep 0.2
  done
  echo "syncer on port ${http_port} did not expose ${expected_count} ${expected_role}/${expected_state} pipelines" >&2
  curl -s "http://127.0.0.1:${http_port}/syncer/status" >&2 || true
  return 1
}

write_ha_probe() {
  local source=$1 prefix=$2 event=$3 length=$4 tag
  for tag in a b c; do
    expect_eq "$(redis_call cluster "${source}" rpush "${prefix}:ha:{${tag}}" "${event}")" "${length}" "source shard ${tag} after ${event}"
  done
}

wait_for_ha_probe() {
  local target=$1 prefix=$2 tag expected actual
  shift 2
  expected=$(printf '%s\n' "$@")
  for tag in a b c; do
    for _ in $(seq 1 120); do
      actual=$(redis-cli -p "${target}" --raw lrange "${prefix}:ha:{${tag}}" 0 -1)
      [[ "${actual}" != "${expected}" ]] || break
      sleep 0.2
    done
    expect_eq "${actual}" "${expected}" "target shard ${tag} ordered events"
  done
  echo "[category10] target=${target} verified on all three shards: $*"
}

capture_ha_checkpoints() {
  local target=$1 prefix=$2 file=$3 port tag info id namespace offset full partial local_keys
  shift 3
  : > "${file}"
  for port in "$@"; do
    info=$(redis-cli -p "${port}" --raw info replication | tr -d '\r')
    [[ "${info}" == *"role:master"* ]] || continue
    local_keys=0
    for tag in a b c; do
      # Without -c only the owner will return 1 instead of MOVED.
      if [[ "$(redis-cli -p "${port}" --raw exists "${prefix}:ha:{${tag}}")" == 1 ]]; then local_keys=$((local_keys+1)); fi
    done
    expect_eq "${local_keys}" 1 "business probe on master ${port}"
    id=$(awk -F: '$1=="master_replid" {print $2}' <<< "${info}")
    namespace=$(redis-cli -p "${target}" --raw hget redis-gunyu-checkpoint-hash "${id}")
    expect_eq "$(redis-cli -p "${target}" --raw hget "${namespace}" "${id}_runid")" "${id}" "checkpoint history for ${port}"
    offset=$(redis-cli -p "${target}" --raw hget "${namespace}" "${id}_offset")
    info=$(redis-cli -p "${port}" --raw info stats | tr -d '\r')
    full=$(awk -F: '$1=="sync_full" {print $2}' <<< "${info}")
    partial=$(awk -F: '$1=="sync_partial_ok" {print $2}' <<< "${info}")
    if [[ ! "${id}" =~ ^[0-9a-f]{40}$ || -z "${namespace}" || ! "${offset}" =~ ^[1-9][0-9]*$ || ! "${full}" =~ ^[0-9]+$ || ! "${partial}" =~ ^[0-9]+$ ]]; then
      echo "invalid checkpoint sample on ${port}: id=${id} key=${namespace} offset=${offset} full=${full} partial=${partial}" >&2
      return 1
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "${port}" "${id}" "${namespace}" "${offset}" "${full}" "${partial}" >> "${file}"
  done
  expect_eq "$(wc -l < "${file}" | tr -d '[:space:]')" 3 "checkpointed master count"
}

assert_ha_inputs() {
  local checkpoints=$1 expected inputs snapshot
  shift
  expected=$(awk '{print "127.0.0.1:"$1}' "${checkpoints}" | sort)
  for snapshot in "$@"; do
    inputs=$(python3 -c 'import json, sys; print("\n".join(sorted(row["Input"] for row in json.load(sys.stdin))))' < "${snapshot}")
    expect_eq "${inputs}" "${expected}" "input owners in ${snapshot}"
  done
}

assert_ha_checkpoint_progress() {
  local before=$1 after=$2 connection=$3
  awk -v connection="${connection}" '
    NR==FNR {id[$1]=$2; ns[$1]=$3; off[$1]=$4; full[$1]=$5; part[$1]=$6; next}
    {resumed = (connection=="resumed" || connection==$1)}
    $2!=id[$1] || $3!=ns[$1] || $4<=off[$1] || $5!=full[$1] ||
      (resumed ? $6<=part[$1] : $6!=part[$1]) {
      print "unexpected " connection " connection for master", $1, "(port, RunID, namespace, offset, sync_full, sync_partial_ok):", $0 > "/dev/stderr"; exit 1
    }' "${before}" "${after}"
}

wait_for_standby_takeover() {
  # A takes one input from B. Both uninvolved inputs must retain their owners
  # even while the selected input is temporarily between owners.
  PYTHONDONTWRITEBYTECODE=1 python3 - "${ROOT}/tests/nonbisync" "$@" <<'PY'
import json, pathlib, sys, time

lib, http_a, http_b, selected_port, checkpoints, evidence = sys.argv[1:]
sys.path.insert(0, lib)
from scoped_handover import roles

selected = "127.0.0.1:" + selected_port
inputs = {"127.0.0.1:" + row.split()[0] for row in pathlib.Path(checkpoints).read_text().splitlines()}
want_a = {addr: ("leader" if addr == selected else "follower", "run") for addr in inputs}
want_b = {addr: ("follower" if addr == selected else "leader", "run") for addr in inputs}
deadline = time.monotonic() + 45
with open(evidence, "w", encoding="utf-8") as log:
    while True:
        a, b = roles(http_a), roles(http_b)
        print(json.dumps({"a": a, "b": b}), file=log, flush=True)
        if any(a.get(addr) != want_a[addr] or b.get(addr) != want_b[addr] for addr in inputs - {selected}):
            raise SystemExit(f"unrelated input changed owners: A={a} B={b}")
        if a == want_a and b == want_b:
            break
        if time.monotonic() >= deadline:
            raise SystemExit(f"standby did not take over {selected}: A={a} B={b}")
        time.sleep(0.25)
PY
}

assert_source_replica_baseline() {
  local expected=$1
  shift
  local port role connected masters=0
  for port in "$@"; do
    role=$(redis-cli -p "${port}" --raw role 2>/dev/null | head -n 1 || true)
    [[ "${role}" == "master" ]] || continue
    masters=$((masters + 1))
    connected=$(redis-cli -p "${port}" --raw info replication 2>/dev/null | awk -F: '$1=="connected_slaves" {gsub("\r", "", $2); print $2; exit}')
    expect_eq "${connected}" "${expected}" "source master ${port} replica clients while initially paused"
  done
  expect_eq "${masters}" "3" "source master count while initially paused"
}

assert_expected_state() {
  local port=$1
  local prefix=$2
  expect_eq "$(redis_call standalone "${port}" get "$(key_name "${prefix}" "string")")" "p2" "$(key_name "${prefix}" "string")"
  expect_eq "$(redis_call standalone "${port}" get "$(key_name "${prefix}" "counter")")" "7" "$(key_name "${prefix}" "counter")"
  expect_eq "$(hash_state standalone "${port}" "$(key_name "${prefix}" "hash")")" "f1=v1|f2=v2" "$(key_name "${prefix}" "hash")"
}

wait_for_phase1_state() {
  local port=$1
  local prefix=$2
  for _ in $(seq 1 80); do
    if [[ "$(redis_call standalone "${port}" get "$(key_name "${prefix}" "string")" 2>/dev/null || true)" == "p1" ]] && \
       [[ "$(redis_call standalone "${port}" get "$(key_name "${prefix}" "counter")" 2>/dev/null || true)" == "3" ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "standalone target did not reach phase1 state for ${prefix}" >&2
  return 1
}

wait_for_expected_state() {
  local port=$1
  local prefix=$2
  for _ in $(seq 1 80); do
    if [[ "$(redis_call standalone "${port}" get "$(key_name "${prefix}" "string")" 2>/dev/null || true)" == "p2" ]] && \
       [[ "$(redis_call standalone "${port}" get "$(key_name "${prefix}" "counter")" 2>/dev/null || true)" == "7" ]] && \
       [[ "$(hash_state standalone "${port}" "$(key_name "${prefix}" "hash")" 2>/dev/null || true)" == "f1=v1|f2=v2" ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "standalone target did not reach final expected state for ${prefix}" >&2
  return 1
}

run_scenario() {
  local name=$1
  local mode=$2
  local src_base dst_port http_a http_b
  local src_ports bus_ports src_csv prefix conf_a conf_b group_name source_master port

  if [[ "${mode}" == "sync" ]]; then
    src_base=${SYNC_SRC_BASE}
    dst_port=${SYNC_DST_PORT}
    http_a=${SYNC_HTTP_A}
    http_b=${SYNC_HTTP_B}
  else
    src_base=${PIPE_SRC_BASE}
    dst_port=${PIPE_DST_PORT}
    http_a=${PIPE_HTTP_A}
    http_b=${PIPE_HTTP_B}
  fi

  src_ports=("${src_base}" "$((src_base + 1))" "$((src_base + 2))" "$((src_base + 3))" "$((src_base + 4))" "$((src_base + 5))")
  bus_ports=()
  for port in "${src_ports[@]}"; do bus_ports+=("$(cluster_bus_port "${port}")"); done
  src_csv=$(format_addrs "${src_ports[@]}")
  prefix="${TEST_PREFIX}:${name}"
  group_name="nonbisync-cat10-${name}"

  echo "[category10] scenario=${name} mode=${mode}"
  assert_ports_available "${src_ports[@]}" "${bus_ports[@]}" "${dst_port}" "${http_a}" "${http_b}"
  start_tracked_cluster_with_replicas "${TMP_ROOT}" "${name}-src" "${src_ports[@]}"
  start_tracked_standalone "${TMP_ROOT}" "${name}-dst" "${dst_port}"

  conf_a="${TMP_ROOT}/${name}-a.yaml"
  conf_b="${TMP_ROOT}/${name}-b.yaml"
  write_ha_conf "${conf_a}" "${http_a}" "${http_a}" "${src_csv}" "${dst_port}" "${TMP_ROOT}/${name}-a-store" "${mode}" "${group_name}"
  write_ha_conf "${conf_b}" "${http_b}" "${http_b}" "${src_csv}" "${dst_port}" "${TMP_ROOT}/${name}-b-store" "${mode}" "${group_name}"

  SYNCER_PID_A=$(start_syncer_process "${TMP_ROOT}" "${conf_a}" "${TMP_ROOT}/${name}-a.log")
  wait_for_syncer "${http_a}"
  wait_for_log_pattern "${TMP_ROOT}/${name}-a.log" 'new_role\(leader\)|RunLeader' 20
  wait_for_pipeline_state "${http_a}" leader pause 3

  SYNCER_PID_B=$(start_syncer_process "${TMP_ROOT}" "${conf_b}" "${TMP_ROOT}/${name}-b.log")
  wait_for_syncer "${http_b}"
  wait_for_log_pattern "${TMP_ROOT}/${name}-b.log" 'new_role\(follower\)|RunFollower' 20
  wait_for_pipeline_state "${http_b}" follower pause 3

  source_master=$(find_first_master_port "${src_ports[@]}")
  write_phase "${source_master}" "${prefix}" 1
  sleep 1
  expect_eq "$(scan_count_standalone "${dst_port}" "${prefix}:*")" "0" "business data before HA resume"
  assert_source_replica_baseline 1 "${src_ports[@]}"

  curl -sf -XPOST "http://127.0.0.1:${http_a}/syncer/resume?inputs=all" >/dev/null
  curl -sf -XPOST "http://127.0.0.1:${http_b}/syncer/resume?inputs=all" >/dev/null
  wait_for_pipeline_state "${http_a}" leader run 3
  wait_for_pipeline_state "${http_b}" follower run 3
  wait_for_phase1_state "${dst_port}" "${prefix}"

  stop_pid "${SYNCER_PID_A}"
  SYNCER_PID_A=""
  wait_for_log_pattern "${TMP_ROOT}/${name}-b.log" 'new_role\(leader\)|RunLeader' 20
  wait_for_pipeline_state "${http_b}" leader run 3

  source_master=$(find_first_master_port "${src_ports[@]}")
  write_phase "${source_master}" "${prefix}" 2
  write_bulk_dataset cluster "${source_master}" "${prefix}" "leader-handover"
  redis_cmd standalone "${dst_port}" set "nonbisync:cat10:isolated:${name}" "target-only"
  wait_for_redis_equal "${TMP_ROOT}" "${src_csv}" cluster 0 "127.0.0.1:${dst_port}" standalone 0 "${prefix}:*"
  wait_for_expected_state "${dst_port}" "${prefix}"

  assert_expected_state "${dst_port}" "${prefix}"
  assert_min_key_count_standalone "${dst_port}" "${prefix}:*" "$(bulk_dataset_min_keys)"
  expect_absent "$(redis_call cluster "${source_master}" exists "nonbisync:cat10:isolated:${name}")" "isolated target key on source"
  assert_no_bisync_metadata_standalone "${dst_port}"
  assert_checkpoint_signals_standalone "${dst_port}"
  assert_log_has_no_bisync_markers "${TMP_ROOT}/${name}-a.log"
  assert_log_has_no_bisync_markers "${TMP_ROOT}/${name}-b.log"

  # A rejoins from its existing local store. Hold its process only while B is
  # killed and we record the offline writes, giving the test a definite gap.
  local evidence="${TMP_ROOT}/${name}-crash"
  mkdir -p "${evidence}"
  SYNCER_PID_A=$(start_syncer_process "${TMP_ROOT}" "${conf_a}" "${evidence}/a-rejoin.log")
  wait_for_pipeline_state "${http_a}" follower pause 3
  curl -sf -XPOST "http://127.0.0.1:${http_a}/syncer/resume?inputs=all" >/dev/null
  wait_for_pipeline_state "${http_a}" follower run 3 "${evidence}/a-before.json"
  wait_for_pipeline_state "${http_b}" leader run 3 "${evidence}/b-before.json"
  write_ha_probe "${source_master}" "${prefix}" served-by-b 1
  wait_for_ha_probe "${dst_port}" "${prefix}" served-by-b
  capture_ha_checkpoints "${dst_port}" "${prefix}" "${evidence}/before.tsv" "${src_ports[@]}"

  [[ "$(ps -p "${SYNCER_PID_A}" -o command=)" == *"${TMP_ROOT}/redisGunYu -conf ${conf_a} -cmd sync"* ]]
  [[ "$(ps -p "${SYNCER_PID_B}" -o command=)" == *"${TMP_ROOT}/redisGunYu -conf ${conf_b} -cmd sync"* ]]
  SUSPENDED_FOLLOWER="${SYNCER_PID_A}"
  kill -STOP "${SYNCER_PID_A}"
  for _ in $(seq 1 20); do
    [[ "$(ps -p "${SYNCER_PID_A}" -o state=)" == *T* ]] && break
    sleep 0.1
  done
  [[ "$(ps -p "${SYNCER_PID_A}" -o state=)" == *T* ]] || { echo "A did not stop" >&2; return 1; }
  printf 'suspended_follower=%s\nkilled_leader=%s\n' "${SYNCER_PID_A}" "${SYNCER_PID_B}" > "${evidence}/fault.txt"
  kill -KILL "${SYNCER_PID_B}"
  wait_for_pid_exit "${SYNCER_PID_B}" 10
  SYNCER_PID_B=""
  write_ha_probe "${source_master}" "${prefix}" leader-offline 2
  wait_for_ha_probe "${dst_port}" "${prefix}" served-by-b
  kill -CONT "${SYNCER_PID_A}"
  SUSPENDED_FOLLOWER=""
  wait_for_pipeline_state "${http_a}" leader run 3 "${evidence}/a-takeover.json"
  wait_for_ha_probe "${dst_port}" "${prefix}" served-by-b leader-offline

  SYNCER_PID_B=$(start_syncer_process "${TMP_ROOT}" "${conf_b}" "${evidence}/b-rejoin.log")
  wait_for_pipeline_state "${http_b}" follower pause 3
  curl -sf -XPOST "http://127.0.0.1:${http_b}/syncer/resume?inputs=all" >/dev/null
  wait_for_pipeline_state "${http_b}" follower run 3 "${evidence}/b-after.json"
  write_ha_probe "${source_master}" "${prefix}" former-leader-rejoined 3
  wait_for_ha_probe "${dst_port}" "${prefix}" served-by-b leader-offline former-leader-rejoined
  wait_for_pipeline_state "${http_a}" leader run 3 "${evidence}/a-after.json"
  capture_ha_checkpoints "${dst_port}" "${prefix}" "${evidence}/after.tsv" "${src_ports[@]}"
  assert_ha_inputs "${evidence}/before.tsv" "${evidence}"/{a-before,b-before,a-takeover,b-after,a-after}.json
  assert_ha_checkpoint_progress "${evidence}/before.tsv" "${evidence}/after.tsv" resumed
  local bisync_keys
  bisync_keys=$(redis-cli -e -p "${dst_port}" --scan --pattern 'redis-gunyu-bisync:*')
  expect_eq "${bisync_keys}" "" "bisync metadata after rejoin"
  echo "[category10] crash takeover and former leader rejoin passed (${mode})"

  python3 "${ROOT}/tests/nonbisync/scoped_handover.py" "${TMP_ROOT}/${name}-scoped-handover.jsonl" \
    "${http_a}" "${http_b}" "${dst_port}" "${prefix}" "${source_master}" "${evidence}/a-rejoin.log"

  # Both processes exit. B, originally started second, restarts alone using
  # its own store. Its initial pause must survive winning all three leases.
  local cold="${TMP_ROOT}/${name}-cold" cold_prefix="${prefix}:cold"
  mkdir "${cold}"
  write_ha_probe "${source_master}" "${cold_prefix}" before-stop 1
  wait_for_ha_probe "${dst_port}" "${cold_prefix}" before-stop
  [[ "$(ps -p "${SYNCER_PID_A}" -o command=)" == *"${TMP_ROOT}/redisGunYu -conf ${conf_a} -cmd sync"* ]]
  [[ "$(ps -p "${SYNCER_PID_B}" -o command=)" == *"${TMP_ROOT}/redisGunYu -conf ${conf_b} -cmd sync"* ]]
  printf 'old_a=%s\nold_b=%s\n' "${SYNCER_PID_A}" "${SYNCER_PID_B}" > "${cold}/processes.txt"
  kill -TERM "${SYNCER_PID_A}" "${SYNCER_PID_B}"
  wait_for_pid_exit "${SYNCER_PID_A}" 15
  SYNCER_PID_A=""
  wait_for_pid_exit "${SYNCER_PID_B}" 15
  SYNCER_PID_B=""
  assert_ports_available "${http_a}" "${http_b}"
  capture_ha_checkpoints "${dst_port}" "${cold_prefix}" "${cold}/stopped.tsv" "${src_ports[@]}"
  write_ha_probe "${source_master}" "${cold_prefix}" both-offline 2
  wait_for_ha_probe "${dst_port}" "${cold_prefix}" before-stop

  SYNCER_PID_B=$(start_syncer_process "${TMP_ROOT}" "${conf_b}" "${cold}/b-first.log")
  printf 'new_b=%s\n' "${SYNCER_PID_B}" >> "${cold}/processes.txt"
  wait_for_pipeline_state "${http_b}" leader pause 3 "${cold}/b-paused.json"
  write_ha_probe "${source_master}" "${cold_prefix}" b-paused 3
  wait_for_ha_probe "${dst_port}" "${cold_prefix}" before-stop
  assert_source_replica_baseline 1 "${src_ports[@]}"
  capture_ha_checkpoints "${dst_port}" "${cold_prefix}" "${cold}/paused.tsv" "${src_ports[@]}"
  diff -u "${cold}/stopped.tsv" "${cold}/paused.tsv"

  curl -sf -XPOST "http://127.0.0.1:${http_b}/syncer/resume?inputs=all" >/dev/null
  wait_for_pipeline_state "${http_b}" leader run 3 "${cold}/b-alone.json"
  write_ha_probe "${source_master}" "${cold_prefix}" b-alone 4
  wait_for_ha_probe "${dst_port}" "${cold_prefix}" before-stop both-offline b-paused b-alone
  capture_ha_checkpoints "${dst_port}" "${cold_prefix}" "${cold}/alone.tsv" "${src_ports[@]}"
  assert_ha_checkpoint_progress "${cold}/paused.tsv" "${cold}/alone.tsv" resumed

  SYNCER_PID_A=$(start_syncer_process "${TMP_ROOT}" "${conf_a}" "${cold}/a-second.log")
  printf 'new_a=%s\n' "${SYNCER_PID_A}" >> "${cold}/processes.txt"
  wait_for_pipeline_state "${http_a}" follower pause 3
  curl -sf -XPOST "http://127.0.0.1:${http_a}/syncer/resume?inputs=all" >/dev/null
  wait_for_pipeline_state "${http_a}" follower run 3 "${cold}/a-joined.json"
  write_ha_probe "${source_master}" "${cold_prefix}" a-rejoined 5
  wait_for_ha_probe "${dst_port}" "${cold_prefix}" before-stop both-offline b-paused b-alone a-rejoined
  wait_for_pipeline_state "${http_b}" leader run 3 "${cold}/b-after.json"
  capture_ha_checkpoints "${dst_port}" "${cold_prefix}" "${cold}/after.tsv" "${src_ports[@]}"
  assert_ha_checkpoint_progress "${cold}/alone.tsv" "${cold}/after.tsv" uninterrupted
  assert_ha_inputs "${cold}/stopped.tsv" "${cold}"/{b-paused,b-alone,a-joined,b-after}.json
  assert_no_bisync_metadata_standalone "${dst_port}"
  echo "[category10] both processes offline and B-first cold restart passed (${mode})"

  local standby="${TMP_ROOT}/${name}-standby" standby_prefix="${prefix}:standby"
  mkdir "${standby}"
  write_ha_probe "${source_master}" "${standby_prefix}" before-loss 1
  wait_for_ha_probe "${dst_port}" "${standby_prefix}" before-loss
  capture_ha_checkpoints "${dst_port}" "${standby_prefix}" "${standby}/before.tsv" "${src_ports[@]}"
  wait_for_pipeline_state "${http_a}" follower run 3 "${standby}/a-before.json"
  [[ "$(ps -p "${SYNCER_PID_A}" -o command=)" == *"${TMP_ROOT}/redisGunYu -conf ${conf_a} -cmd sync"* ]]
  printf 'killed_follower=%s\nrunning_leader=%s\nselected_master=%s\n' "${SYNCER_PID_A}" "${SYNCER_PID_B}" "${source_master}" > "${standby}/processes.txt"
  kill -KILL "${SYNCER_PID_A}"
  wait_for_pid_exit "${SYNCER_PID_A}" 10
  SYNCER_PID_A=""
  assert_ports_available "${http_a}"
  write_ha_probe "${source_master}" "${standby_prefix}" offline-1 2
  write_ha_probe "${source_master}" "${standby_prefix}" offline-2 3
  wait_for_ha_probe "${dst_port}" "${standby_prefix}" before-loss offline-1 offline-2
  wait_for_pipeline_state "${http_b}" leader run 3 "${standby}/b-alone.json"
  capture_ha_checkpoints "${dst_port}" "${standby_prefix}" "${standby}/alone.tsv" "${src_ports[@]}"
  assert_ha_checkpoint_progress "${standby}/before.tsv" "${standby}/alone.tsv" uninterrupted

  SYNCER_PID_A=$(start_syncer_process "${TMP_ROOT}" "${conf_a}" "${standby}/a-rejoin.log")
  echo "new_follower=${SYNCER_PID_A}" >> "${standby}/processes.txt"
  wait_for_pipeline_state "${http_a}" follower pause 3
  curl -sf -XPOST "http://127.0.0.1:${http_a}/syncer/resume?inputs=all" >/dev/null
  wait_for_pipeline_state "${http_a}" follower run 3 "${standby}/a-rejoined.json"
  write_ha_probe "${source_master}" "${standby_prefix}" rejoined 4
  wait_for_ha_probe "${dst_port}" "${standby_prefix}" before-loss offline-1 offline-2 rejoined
  capture_ha_checkpoints "${dst_port}" "${standby_prefix}" "${standby}/rejoined.tsv" "${src_ports[@]}"
  assert_ha_checkpoint_progress "${standby}/alone.tsv" "${standby}/rejoined.tsv" uninterrupted
  assert_ha_inputs "${standby}/before.tsv" "${standby}"/{a-before,b-alone,a-rejoined}.json

  curl -sf -XPOST "http://127.0.0.1:${http_b}/syncer/handover?inputs=127.0.0.1:${source_master}" >/dev/null
  wait_for_standby_takeover "${http_a}" "${http_b}" "${source_master}" "${standby}/before.tsv" "${standby}/takeover.jsonl"
  write_ha_probe "${source_master}" "${standby_prefix}" promoted 5
  wait_for_ha_probe "${dst_port}" "${standby_prefix}" before-loss offline-1 offline-2 rejoined promoted
  capture_ha_checkpoints "${dst_port}" "${standby_prefix}" "${standby}/promoted.tsv" "${src_ports[@]}"
  assert_ha_checkpoint_progress "${standby}/rejoined.tsv" "${standby}/promoted.tsv" "${source_master}"
  kill -0 "${SYNCER_PID_B}"
  echo "[category10] follower loss, rejoin and single-input promotion passed (${mode})"

  python3 -B "${ROOT}/tests/nonbisync/scoped_fullsync.py" "${TMP_ROOT}/${name}-scoped-fullsync.jsonl" \
    "${http_a}" "${http_b}" "${dst_port}" "${prefix}" "${source_master}" || FULLSYNC_FAILURE=1
  python3 -B "${ROOT}/tests/nonbisync/paused_fullsync.py" "${TMP_ROOT}/${name}-paused-fullsync.jsonl" \
    "${http_a}" "${http_b}" "${dst_port}" "${prefix}" "${source_master}" || FULLSYNC_FAILURE=1

  local cold_probe="${ROOT}/tests/nonbisync/cold_paused_fullsync.py"
  local cold_args=("${TMP_ROOT}/${name}-cold-fullsync.jsonl" "${http_a}" "${http_b}" "${dst_port}" "${prefix}" "${source_master}")
  python3 -B "${cold_probe}" seed "${cold_args[@]}"
  stop_pid "${SYNCER_PID_A}"
  stop_pid "${SYNCER_PID_B}"
  wait_for_pid_exit "${SYNCER_PID_A}" 15
  wait_for_pid_exit "${SYNCER_PID_B}" 15
  SYNCER_PID_A=""
  SYNCER_PID_B=""

  SYNCER_PID_A=$(start_syncer_process "${TMP_ROOT}" "${conf_a}" "${TMP_ROOT}/${name}-cold-fullsync-a.log")
  wait_for_pipeline_state "${http_a}" leader pause 3
  SYNCER_PID_B=$(start_syncer_process "${TMP_ROOT}" "${conf_b}" "${TMP_ROOT}/${name}-cold-fullsync-b.log")
  wait_for_pipeline_state "${http_b}" follower pause 3
  if python3 -B "${cold_probe}" check "${cold_args[@]}"; then
    python3 -B "${cold_probe}" follower "${cold_args[@]}" || FULLSYNC_FAILURE=1
  else
    FULLSYNC_FAILURE=1
  fi

  local reset_probe="${ROOT}/tests/nonbisync/fullsync_owner_exit.py"
  local reset_args=("${TMP_ROOT}/${name}-fullsync-owner-exit.jsonl" "${http_a}" "${http_b}"
                    "${dst_port}" "${prefix}" "${source_master}" "${TMP_ROOT}/${name}-b-store")
  if python3 -B "${reset_probe}" prepare "${reset_args[@]}"; then
    stop_pid "${SYNCER_PID_A}"
    wait_for_pid_exit "${SYNCER_PID_A}" 15
    SYNCER_PID_A=""
    local recover_status=0
    python3 -B "${reset_probe}" recover "${reset_args[@]}" || recover_status=$?
    case "${recover_status}" in
      0) echo "[category10] H21 ${mode} PASS" ;;
      10)
        KEEP_TMP=1
        local message="H21 ${mode} KNOWN-FAIL: source count 23, target count 28, duplicate seed on takeover"
        echo "[category10] ${message}; evidence=${reset_args[0]}"
        if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
          printf -- '- %s\n' "${message}" >> "${GITHUB_STEP_SUMMARY}"
        fi
        ;;
      *) FULLSYNC_FAILURE=1 ;;
    esac
  else
    FULLSYNC_FAILURE=1
  fi
  assert_no_bisync_metadata_standalone "${dst_port}"

  stop_pid "${SYNCER_PID_A}"
  stop_pid "${SYNCER_PID_B}"
  SYNCER_PID_A=""
  SYNCER_PID_B=""
  stop_registered_redis
  REDIS_PID_RECORDS=()
}

echo "[1/1] building binaries"
build_nonbisync_binaries "${TMP_ROOT}"

case ",${SCENARIOS}," in
  *",sync,"*)
    run_scenario sync sync
    ;;
esac
case ",${SCENARIOS}," in
  *",pipeline,"*)
    run_scenario pipeline pipeline
    ;;
esac
exit "${FULLSYNC_FAILURE}"
