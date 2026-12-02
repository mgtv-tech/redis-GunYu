#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT}/tests/nonbisync/lib/test_env.sh"
require_test_commands go redis-server redis-cli curl

TMP_ROOT="${TMPDIR:-/tmp}/redisgunyu-sentinel-e2e"
REDIS_SERVER_BIN="$(resolve_redis_server_bin REDIS_SERVER_BIN REDIS_DEPLOY_ROOT)"
PORT_BASE="${SENTINEL_PORT_BASE:-32900}"
SRC_MASTER_PORT=$((PORT_BASE + 0))
SRC_REPLICA_PORT=$((PORT_BASE + 1))
SRC_SENTINEL_PORTS=("$((PORT_BASE + 2))" "$((PORT_BASE + 3))" "$((PORT_BASE + 4))")
DST_MASTER_PORT=$((PORT_BASE + 5))
DST_REPLICA_PORT=$((PORT_BASE + 6))
DST_SENTINEL_PORTS=("$((PORT_BASE + 7))" "$((PORT_BASE + 8))" "$((PORT_BASE + 9))")
HTTP_PORT=$((PORT_BASE + 10))
REPLAY_MODE="${SENTINEL_REPLAY_MODE:-sync}"
DATA_PASSWORD="gunyu-data-password"
SENTINEL_PASSWORD="gunyu-sentinel-password"
SRC_MASTER_NAME="gunyu-source"
DST_MASTER_NAME="gunyu-target"
SYNCER_PID=""

stop_owned_processes() {
  local pid_file pid
  while IFS= read -r pid_file; do
    [[ -f "${pid_file}" ]] || continue
    pid=$(tr -d '[:space:]' < "${pid_file}")
    if [[ "${pid}" =~ ^[0-9]+$ ]] && kill -0 "${pid}" >/dev/null 2>&1; then
      kill "${pid}" >/dev/null 2>&1 || true
    fi
  done < <(find "${TMP_ROOT}" -type f -name redis.pid 2>/dev/null)
}

write_diagnostics() {
  local port
  {
    echo "timestamp=$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    for port in "${SRC_SENTINEL_PORTS[@]}"; do
      echo "source_sentinel=${port}"
      redis_auth "${SENTINEL_PASSWORD}" "${port}" sentinel master "${SRC_MASTER_NAME}" 2>&1 || true
    done
    for port in "${DST_SENTINEL_PORTS[@]}"; do
      echo "target_sentinel=${port}"
      redis_auth "${SENTINEL_PASSWORD}" "${port}" sentinel master "${DST_MASTER_NAME}" 2>&1 || true
    done
    for port in "${SRC_MASTER_PORT}" "${SRC_REPLICA_PORT}" "${DST_MASTER_PORT}" "${DST_REPLICA_PORT}"; do
      echo "redis_replication=${port}"
      redis_auth "${DATA_PASSWORD}" "${port}" info replication 2>&1 || true
    done
  } >"${TMP_ROOT}/diagnostics.txt"
}

cleanup() {
  local code=$?
  set +e
  if [[ ${code} -ne 0 && -d "${TMP_ROOT}" ]]; then
    write_diagnostics
  fi
  stop_pid "${SYNCER_PID:-}"
  stop_owned_processes
  if [[ "${KEEP_TMP:-0}" != "1" && ${code} == 0 ]]; then
    rm -rf -- "${TMP_ROOT}"
  fi
  exit "${code}"
}
if ! mkdir "${TMP_ROOT}" 2>/dev/null; then
  TMP_ROOT=$(mktemp -d "${TMP_ROOT}.XXXXXX")
fi
echo "artifact_root=${TMP_ROOT}"
for ((port=PORT_BASE; port<=HTTP_PORT; port++)); do
  if port_is_open "${port}"; then echo "occupied test port ${port}" >&2; exit 1; fi
done
trap cleanup EXIT

redis_auth() {
  local password=$1
  local port=$2
  shift 2
  REDISCLI_AUTH="${password}" redis-cli -e -p "${port}" --raw "$@"
}

wait_for_auth_ping() {
  local password=$1
  local port=$2
  for _ in $(seq 1 100); do
    if redis_auth "${password}" "${port}" ping 2>/dev/null | match_regex_quiet '^PONG$'; then
      return 0
    fi
    sleep 0.1
  done
  echo "authenticated Redis on port ${port} did not start" >&2
  return 1
}

wait_for_replica_up() {
  local port=$1
  # Sentinel can publish the new master before it reconfigures the old one.
  for _ in $(seq 1 300); do
    if redis_auth "${DATA_PASSWORD}" "${port}" info replication 2>/dev/null | match_regex_quiet '^master_link_status:up'; then
      return 0
    fi
    sleep 0.1
  done
  echo "replica on port ${port} did not connect to its master" >&2
  return 1
}

verify_owned_redis() {
  local password=$1 port=$2 dir=$3 pid
  wait_for_auth_ping "${password}" "${port}"
  pid=$(redis_auth "${password}" "${port}" info server | tr -d '\r' | sed -n 's/^process_id://p')
  [[ "${pid}" =~ ^[0-9]+$ ]] && [[ "$(<"${dir}/redis.pid")" == "${pid}" ]] || {
    echo "port ${port} does not belong to this fixture" >&2
    return 1
  }
}

sentinel_master_field() {
  local field=$1
  awk -v field="${field}" '$0 == field { if (getline > 0) print; exit }'
}

wait_for_sentinel_group_ready() {
  local master_name=$1
  local expected_master_port=$2
  shift 2
  local port info reported_port flags replicas peers ready

  for _ in $(seq 1 300); do
    ready=1
    for port in "$@"; do
      info=$(redis_auth "${SENTINEL_PASSWORD}" "${port}" sentinel master "${master_name}" 2>/dev/null || true)
      reported_port=$(printf '%s\n' "${info}" | sentinel_master_field port)
      flags=$(printf '%s\n' "${info}" | sentinel_master_field flags)
      replicas=$(printf '%s\n' "${info}" | sentinel_master_field num-slaves)
      peers=$(printf '%s\n' "${info}" | sentinel_master_field num-other-sentinels)
      if [[ "${reported_port}" != "${expected_master_port}" ||
            "${flags}" == *s_down* || "${flags}" == *o_down* ||
            ! "${replicas}" =~ ^[0-9]+$ || "${replicas}" -lt 1 ||
            ! "${peers}" =~ ^[0-9]+$ || "${peers}" -lt 2 ]]; then
        ready=0
        break
      fi
    done
    if [[ ${ready} -eq 1 ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "Sentinel group ${master_name} did not discover its replica and peers" >&2
  return 1
}

start_data_group() {
  local prefix=$1
  local master_port=$2
  local replica_port=$3
  local master_dir="${TMP_ROOT}/${prefix}-master-${master_port}"
  local replica_dir="${TMP_ROOT}/${prefix}-replica-${replica_port}"

  write_standalone_conf "${master_dir}" "${master_port}" "requirepass ${DATA_PASSWORD}
masterauth ${DATA_PASSWORD}"
  "${REDIS_SERVER_BIN}" "${master_dir}/redis.conf"
  verify_owned_redis "${DATA_PASSWORD}" "${master_port}" "${master_dir}"

  write_standalone_conf "${replica_dir}" "${replica_port}" "requirepass ${DATA_PASSWORD}
masterauth ${DATA_PASSWORD}
replicaof 127.0.0.1 ${master_port}"
  "${REDIS_SERVER_BIN}" "${replica_dir}/redis.conf"
  verify_owned_redis "${DATA_PASSWORD}" "${replica_port}" "${replica_dir}"
  wait_for_replica_up "${replica_port}"
}

start_sentinel_group() {
  local prefix=$1
  local master_name=$2
  local master_port=$3
  shift 3
  local port dir
  for port in "$@"; do
    dir="${TMP_ROOT}/${prefix}-sentinel-${port}"
    mkdir -p "${dir}"
    cat > "${dir}/sentinel.conf" <<EOF
port ${port}
bind 127.0.0.1
protected-mode no
daemonize yes
dir ${dir}
pidfile ${dir}/redis.pid
logfile ${dir}/redis.log
requirepass ${SENTINEL_PASSWORD}
sentinel monitor ${master_name} 127.0.0.1 ${master_port} 2
sentinel auth-pass ${master_name} ${DATA_PASSWORD}
sentinel down-after-milliseconds ${master_name} 500
sentinel failover-timeout ${master_name} 5000
sentinel parallel-syncs ${master_name} 1
EOF
    "${REDIS_SERVER_BIN}" "${dir}/sentinel.conf" --sentinel
    verify_owned_redis "${SENTINEL_PASSWORD}" "${port}" "${dir}"
  done
  wait_for_sentinel_group_ready "${master_name}" "${master_port}" "$@"
}

sentinel_master_port() {
  local sentinel_port=$1
  local master_name=$2
  redis_auth "${SENTINEL_PASSWORD}" "${sentinel_port}" sentinel get-master-addr-by-name "${master_name}" | tail -n 1
}

wait_for_master_change() {
  local master_name=$1
  local old_port=$2
  shift 2
  local port current candidate role ready
  for _ in $(seq 1 300); do
    candidate=""
    ready=1
    for port in "$@"; do
      current=$(sentinel_master_port "${port}" "${master_name}" 2>/dev/null || true)
      if [[ -z "${current}" || "${current}" == "${old_port}" ]]; then
        ready=0
        break
      fi
      if [[ -z "${candidate}" ]]; then
        candidate="${current}"
      elif [[ "${candidate}" != "${current}" ]]; then
        ready=0
        break
      fi
    done
    if [[ ${ready} -eq 1 ]]; then
      role=$(redis_auth "${DATA_PASSWORD}" "${candidate}" info replication 2>/dev/null | sed -n 's/^role:\([^[:space:]]*\).*/\1/p' | tr -d '\r' || true)
      if [[ "${role}" == "master" ]]; then
        printf '%s\n' "${candidate}"
        return 0
      fi
    fi
    sleep 0.1
  done
  echo "Sentinel group ${master_name} did not fail over from ${old_port}" >&2
  return 1
}

wait_for_value() {
  local port=$1
  local key=$2
  local expected=$3
  local actual
  for _ in $(seq 1 200); do
    actual=$(redis_auth "${DATA_PASSWORD}" "${port}" get "${key}" 2>/dev/null || true)
    if [[ "${actual}" == "${expected}" ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "key ${key} on port ${port}: expected ${expected}, got ${actual:-<empty>}" >&2
  return 1
}

info_field() {
  redis_auth "${DATA_PASSWORD}" "$1" info "$2" | awk -F: -v k="$3" '$1==k {sub(/\r$/, "", $2); print $2; found=1} END {if (!found) exit 1}'
}

wait_checkpoint() {
  local target=$1 id=$2 minimum=$3 root offset
  for _ in $(seq 1 100); do
    root=$(redis_auth "${DATA_PASSWORD}" "${target}" hget redis-gunyu-checkpoint-hash "${id}")
    if [[ -n "${root}" ]]; then
      offset=$(redis_auth "${DATA_PASSWORD}" "${target}" hget "${root}" "${id}_offset")
      if [[ "${offset}" =~ ^[0-9]+$ ]] && ((offset >= minimum)); then echo "${offset}"; return 0; fi
    fi
    sleep 0.1
  done
  echo "checkpoint for ${id} on ${target}: got ${offset:-missing}, expected >= ${minimum}" >&2
  return 1
}

offline_source_failover() {
  local old=$1 eligible=$2 target=$3 id new_id promoted before full part final limit first backlog_end
  local key=sentinel:e2e:offline evidence="${TMP_ROOT}/offline-source-failover.tsv"
  wait_for_sentinel_group_ready "${SRC_MASTER_NAME}" "${old}" "${SRC_SENTINEL_PORTS[@]}"
  wait_for_replica_up "${eligible}"
  id=$(info_field "${old}" replication master_replid)
  [[ "${id}" =~ ^[0-9a-f]{40}$ ]]
  before=$(wait_checkpoint "${target}" "${id}" 1)
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" rpush "${key}:list" seeded)" 1 'online source event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" incrby "${key}:count" 1)" 1 'online count'
  wait_for_value "${target}" "${key}:count" 1
  before=$(wait_checkpoint "${target}" "${id}" "$((before + 1))")
  stop_pid "${SYNCER_PID}"
  wait_for_pid_exit "${SYNCER_PID}" 15
  SYNCER_PID=""
  before=$(wait_checkpoint "${target}" "${id}" "${before}")
  printf 'old_master\t%s\nold_runid\t%s\nconfirmed_before\t%s\n' "${old}" "${id}" "${before}" > "${evidence}"

  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" rpush "${key}:list" before-promotion)" 2 'offline event on old master'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" incrby "${key}:count" 3)" 4 'old master offline count'
  # Read back on the actual promotion candidate before asking Sentinel to switch.
  wait_for_value "${eligible}" "${key}:count" 4
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" lrange "${key}:list" 0 -1)" $'seeded\nbefore-promotion' 'replica holds old master writes'
  redis_auth "${SENTINEL_PASSWORD}" "${SRC_SENTINEL_PORTS[0]}" sentinel failover "${SRC_MASTER_NAME}" >/dev/null
  promoted=$(wait_for_master_change "${SRC_MASTER_NAME}" "${old}" "${SRC_SENTINEL_PORTS[@]}")
  expect_eq "${promoted}" "${eligible}" 'promoted replica'
  wait_for_replica_up "${old}"
  new_id=$(info_field "${promoted}" replication master_replid)
  [[ "${new_id}" =~ ^[0-9a-f]{40}$ && "${id}" != "${new_id}" ]]
  expect_eq "$(info_field "${promoted}" replication master_replid2)" "${id}" 'previous replication history'
  limit=$(info_field "${promoted}" replication second_repl_offset)
  [[ "${limit}" =~ ^[0-9]+$ ]] && ((before + 1 <= limit)) || { echo "checkpoint exceeds prior history: ${before}/${limit}" >&2; return 1; }
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${promoted}" rpush "${key}:list" after-promotion)" 3 'offline event on new master'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${promoted}" incrby "${key}:count" 5)" 9 'new master offline count'
  first=$(info_field "${promoted}" replication repl_backlog_first_byte_offset)
  backlog_end=$(info_field "${promoted}" replication master_repl_offset)
  printf 'backlog_first\t%s\nbacklog_end\t%s\n' "${first}" "${backlog_end}" >> "${evidence}"
  ((first > 0 && first <= before + 1 && before < backlog_end)) || { echo "promoted master lacks backlog from ${before}" >&2; return 1; }
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${target}" get "${key}:count")" 1 'target count while GunYu is down'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${target}" lrange "${key}:list" 0 -1)" seeded 'target events while GunYu is down'
  full=$(info_field "${promoted}" stats sync_full)
  part=$(info_field "${promoted}" stats sync_partial_ok)
  printf 'new_master\t%s\nnew_runid\t%s\nsecond_repl_offset\t%s\n' "${promoted}" "${new_id}" "${limit}" >> "${evidence}"

  local log="${TMP_ROOT}/offline-source-restart.log" first_replay handshake
  SYNCER_PID=$(start_syncer_process "${TMP_ROOT}" "${CONF_FILE}" "${log}")
  wait_for_syncer "${HTTP_PORT}"
  wait_for_value "${target}" "${key}:count" 9
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${promoted}" rpush "${key}:list" restarted)" 4 'live event after restart'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${promoted}" incrby "${key}:count" 7)" 16 'live count after restart'
  wait_for_value "${target}" "${key}:count" 16
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${target}" lrange "${key}:list" 0 -1)" $'seeded\nbefore-promotion\nafter-promotion\nrestarted' 'ordered events across both RunIDs'
  final=$(wait_checkpoint "${target}" "${new_id}" "$((before + 1))")
  handshake=$(awk '/psync : runId\(/ {print; exit}' "${log}")
  first_replay=$(awk '/send (aof|rdb) :/ {print; exit}' "${log}")
  printf 'handshake\t%s\nfirst_replay\t%s\n' "${handshake}" "${first_replay}" >> "${evidence}"
  [[ "${handshake}" == *"psync : runId(${new_id} - ${id}), local({0 ${id} "*", rdb(0)" ]] || {
    echo "unexpected replication history: ${handshake}" >&2; return 1
  }
  [[ "${first_replay}" == *"send aof : runId(${new_id}), offset(${before}),"* ]] || {
    echo "unexpected first replay after failover: ${first_replay}" >&2; return 1
  }
  expect_eq "$(info_field "${promoted}" stats sync_full)" "${full}" 'full syncs on promoted master'
  expect_eq "$(info_field "${promoted}" stats sync_partial_ok)" "$((part + 1))" 'new partial sync on promoted master'
  printf 'confirmed_after\t%s\nfull\t%s->%s\npartial\t%s->%s\ncounter\t16\nevents\tseeded before-promotion after-promotion restarted\n' \
    "${final}" "${full}" "${full}" "${part}" "$((part + 1))" >> "${evidence}"
}

offline_target_failover() {
  local src=$1 old=$2 candidate=$3 key=sentinel:e2e:offline-target
  local evidence="${TMP_ROOT}/offline-target-failover.tsv" log="${TMP_ROOT}/offline-target-restart.log"
  local id namespace frozen promoted first last full partial final replay port
  local events=$'seeded\nbefore-promotion\nafter-promotion\nlive'
  wait_for_sentinel_group_ready "${DST_MASTER_NAME}" "${old}" "${DST_SENTINEL_PORTS[@]}"
  wait_for_replica_up "${candidate}"
  expect_eq "$(info_field "${candidate}" replication master_port)" "${old}" 'target replication upstream'
  id=$(info_field "${src}" replication master_replid)
  [[ "${id}" =~ ^[0-9a-f]{40}$ ]]
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" set "${key}:private" target-only)" OK 'target-only seed'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" rpush "${key}:list" seeded)" 1 'source seed event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" incrby "${key}:count" 2)" 2 'source seed count'
  wait_for_value "${old}" "${key}:count" 2
  stop_pid "${SYNCER_PID}"
  wait_for_pid_exit "${SYNCER_PID}" 15
  SYNCER_PID=""

  # Only qualify data and the checkpoint already present on the promotion candidate.
  frozen=$(wait_checkpoint "${old}" "${id}" 1)
  namespace=$(redis_auth "${DATA_PASSWORD}" "${old}" hget redis-gunyu-checkpoint-hash "${id}")
  printf 'source_master\t%s\nsource_runid\t%s\nold_target\t%s\ncandidate\t%s\nnamespace\t%s\nfrozen\t%s\n' \
    "${src}" "${id}" "${old}" "${candidate}" "${namespace}" "${frozen}" > "${evidence}"
  wait_for_value "${candidate}" "${key}:count" 2
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${candidate}" lrange "${key}:list" 0 -1)" seeded 'candidate seed event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${candidate}" get "${key}:private")" target-only 'candidate private key'
  expect_eq "$(wait_checkpoint "${candidate}" "${id}" "${frozen}")" "${frozen}" 'candidate checkpoint'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${candidate}" hget redis-gunyu-checkpoint-hash "${id}")" "${namespace}" 'candidate checkpoint namespace'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${candidate}" hget "${namespace}" "${id}_runid")" "${id}" 'candidate checkpoint RunID'

  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" rpush "${key}:list" before-promotion)" 2 'first offline event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" incrby "${key}:count" 7)" 9 'first offline count'
  redis_auth "${SENTINEL_PASSWORD}" "${DST_SENTINEL_PORTS[0]}" sentinel failover "${DST_MASTER_NAME}" >/dev/null
  promoted=$(wait_for_master_change "${DST_MASTER_NAME}" "${old}" "${DST_SENTINEL_PORTS[@]}")
  expect_eq "${promoted}" "${candidate}" 'promoted target'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" rpush "${key}:list" after-promotion)" 3 'second offline event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" incrby "${key}:count" 11)" 20 'second offline count'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${promoted}" get "${key}:count")" 2 'promoted target before restart'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${promoted}" lrange "${key}:list" 0 -1)" seeded 'promoted target events before restart'
  expect_eq "$(wait_checkpoint "${promoted}" "${id}" "${frozen}")" "${frozen}" 'checkpoint across election'
  expect_eq "$(info_field "${src}" replication master_replid)" "${id}" 'unchanged source history'
  first=$(info_field "${src}" replication repl_backlog_first_byte_offset)
  last=$(info_field "${src}" replication master_repl_offset)
  printf 'promoted_target\t%s\nbacklog_first\t%s\nbacklog_end\t%s\n' "${promoted}" "${first}" "${last}" >> "${evidence}"
  (( first > 0 && first <= frozen + 1 && frozen < last )) || { echo "source lacks backlog from ${frozen}" >&2; return 1; }
  full=$(info_field "${src}" stats sync_full)
  partial=$(info_field "${src}" stats sync_partial_ok)

  SYNCER_PID=$(start_syncer_process "${TMP_ROOT}" "${CONF_FILE}" "${log}")
  wait_for_syncer "${HTTP_PORT}"
  wait_for_value "${promoted}" "${key}:count" 20
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${promoted}" lrange "${key}:list" 0 -1)" "${events%$'\nlive'}" 'offline events on new target'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" rpush "${key}:list" live)" 4 'live event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" incrby "${key}:count" 13)" 33 'live count'
  wait_for_replica_up "${old}"
  expect_eq "$(info_field "${old}" replication master_port)" "${promoted}" 'demoted target follows promoted target'
  for port in "${promoted}" "${old}"; do
    wait_for_value "${port}" "${key}:count" 33
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" lrange "${key}:list" 0 -1)" "${events}" 'target event order'
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" get "${key}:private")" target-only 'preserved target-only key'
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" hget redis-gunyu-checkpoint-hash "${id}")" "${namespace}" 'resumed namespace'
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" --scan --pattern 'redis-gunyu-bisync:*')" "" 'non-bisync target metadata'
  done
  final=$(wait_checkpoint "${promoted}" "${id}" "$((frozen + 1))")
  replay=$(awk '/send (aof|rdb) :/ {print; exit}' "${log}")
  printf 'resumed\t%s\nfirst_replay\t%s\n' "${final}" "${replay}" >> "${evidence}"
  [[ "${replay}" == *"send aof : runId(${id}), offset(${frozen}),"* ]] || { echo "unexpected replay after target failover: ${replay}" >&2; return 1; }
  expect_eq "$(info_field "${src}" stats sync_full)" "${full}" 'source full syncs'
  expect_eq "$(info_field "${src}" stats sync_partial_ok)" "$((partial + 1))" 'source partial syncs'
  printf 'full\t%s->%s\npartial\t%s->%s\ncounter\t33\nevents\tseeded before-promotion after-promotion live\n' \
    "${full}" "${full}" "${partial}" "$((partial + 1))" >> "${evidence}"
}

# H23. Both Sentinel promotions complete before GunYu can discover either new endpoint.
append_failover_event() {
  local port=$1 key=$2 event=$3 length=$4 increment=$5 count=$6
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" rpush "${key}:list" "${event}")" "${length}" "source event ${event}"
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" incrby "${key}:count" "${increment}")" "${count}" "source count after ${event}"
}

promote_confirmed_replica() {
  local name=$1 old=$2 candidate=$3
  shift 3
  wait_for_sentinel_group_ready "${name}" "${old}" "$@"
  wait_for_replica_up "${candidate}"
  expect_eq "$(info_field "${candidate}" replication master_port)" "${old}" "${name} candidate upstream"
  expect_eq "$(redis_auth "${SENTINEL_PASSWORD}" "$1" sentinel failover "${name}")" OK "${name} failover request"
  expect_eq "$(wait_for_master_change "${name}" "${old}" "$@")" "${candidate}" "${name} elected master"
  wait_for_replica_up "${old}"
  expect_eq "$(info_field "${old}" replication master_port)" "${candidate}" "${name} demoted master upstream"
}

offline_both_failover() {
  local order=$1 src=$2 new_src=$3 dst=$4 new_dst=$5
  local key="sentinel:e2e:both:${order}" evidence="${TMP_ROOT}/both-${order}.tsv" log="${TMP_ROOT}/both-${order}.log"
  local id next namespace frozen boundary first last full partial caught final port replay
  local offline_offset live_offset port_offset markers
  local events=$'seed\noffline\nbetween\nafter-both\nlive'
  id=$(info_field "${src}" replication master_replid)
  [[ "${id}" =~ ^[0-9a-f]{40}$ ]]
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${dst}" set "${key}:private" keep)" OK 'seed target-only key'
  append_failover_event "${src}" "${key}" seed 1 2 2
  wait_for_value "${dst}" "${key}:count" 2
  stop_pid "${SYNCER_PID}"
  wait_for_pid_exit "${SYNCER_PID}" 15
  printf 'order\t%s\nstopped_pid\t%s\nsource\t%s->%s\ntarget\t%s->%s\nold_runid\t%s\n' \
    "${order}" "${SYNCER_PID}" "${src}" "${new_src}" "${dst}" "${new_dst}" "${id}" > "${evidence}"
  SYNCER_PID=""

  frozen=$(wait_checkpoint "${dst}" "${id}" 1)
  namespace=$(redis_auth "${DATA_PASSWORD}" "${dst}" hget redis-gunyu-checkpoint-hash "${id}")
  wait_for_value "${new_dst}" "${key}:count" 2
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_dst}" lrange "${key}:list" 0 -1)" seed 'target candidate ledger'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_dst}" get "${key}:private")" keep 'target candidate private key'
  expect_eq "$(wait_checkpoint "${new_dst}" "${id}" "${frozen}")" "${frozen}" 'target candidate checkpoint'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_dst}" hget redis-gunyu-checkpoint-hash "${id}")" "${namespace}" 'target candidate namespace'
  printf 'namespace\t%s\nfrozen\t%s\n' "${namespace}" "${frozen}" >> "${evidence}"
  append_failover_event "${src}" "${key}" offline 2 3 5
  wait_for_value "${new_src}" "${key}:count" 5
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_src}" lrange "${key}:list" 0 -1)" $'seed\noffline' 'source candidate ledger'

  if [[ "${order}" == source-first ]]; then
    promote_confirmed_replica "${SRC_MASTER_NAME}" "${src}" "${new_src}" "${SRC_SENTINEL_PORTS[@]}"
    append_failover_event "${new_src}" "${key}" between 3 7 12
    promote_confirmed_replica "${DST_MASTER_NAME}" "${dst}" "${new_dst}" "${DST_SENTINEL_PORTS[@]}"
  else
    promote_confirmed_replica "${DST_MASTER_NAME}" "${dst}" "${new_dst}" "${DST_SENTINEL_PORTS[@]}"
    append_failover_event "${src}" "${key}" between 3 7 12
    wait_for_value "${new_src}" "${key}:count" 12
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_src}" lrange "${key}:list" 0 -1)" $'seed\noffline\nbetween' 'source candidate writes between elections'
    promote_confirmed_replica "${SRC_MASTER_NAME}" "${src}" "${new_src}" "${SRC_SENTINEL_PORTS[@]}"
  fi
  append_failover_event "${new_src}" "${key}" after-both 4 11 23
  # Sample after the business commands. A subsequent replicated write gives
  # GunYu a publishable checkpoint even if a PING follows the last increment.
  offline_offset=$(info_field "${new_src}" replication master_repl_offset)
  (( offline_offset > frozen ))
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_src}" set "${key}:barrier" offline-end)" OK 'source offline barrier'
  printf 'offline_source_offset\t%s\n' "${offline_offset}" >> "${evidence}"
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_dst}" get "${key}:count")" 2 'target count before GunYu restart'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_dst}" lrange "${key}:list" 0 -1)" seed 'target list before GunYu restart'
  expect_eq "$(wait_checkpoint "${new_dst}" "${id}" "${frozen}")" "${frozen}" 'target checkpoint before restart'
  next=$(info_field "${new_src}" replication master_replid)
  [[ "${next}" =~ ^[0-9a-f]{40}$ && "${id}" != "${next}" ]]
  expect_eq "$(info_field "${new_src}" replication master_replid2)" "${id}" 'previous source history'
  boundary=$(info_field "${new_src}" replication second_repl_offset)
  first=$(info_field "${new_src}" replication repl_backlog_first_byte_offset)
  last=$(info_field "${new_src}" replication master_repl_offset)
  printf 'new_runid\t%s\nsecond_repl_offset\t%s\nbacklog_first\t%s\nbacklog_end\t%s\n' "${next}" "${boundary}" "${first}" "${last}" >> "${evidence}"
  (( first > 0 && first <= frozen + 1 && frozen + 1 <= boundary && frozen < last )) || { echo "source history does not cover checkpoint ${frozen}" >&2; return 1; }
  full=$(info_field "${new_src}" stats sync_full)
  partial=$(info_field "${new_src}" stats sync_partial_ok)
  SYNCER_PID=$(start_syncer_process "${TMP_ROOT}" "${CONF_FILE}" "${log}")
  wait_for_syncer "${HTTP_PORT}"
  printf 'restarted_pid\t%s\n' "${SYNCER_PID}" >> "${evidence}"
  wait_for_value "${new_dst}" "${key}:count" 23
  wait_for_value "${new_dst}" "${key}:barrier" offline-end
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_dst}" lrange "${key}:list" 0 -1)" "${events%$'\nlive'}" 'offline ledger on promoted target'
  caught=$(wait_checkpoint "${new_dst}" "${next}" "${offline_offset}")
  append_failover_event "${new_src}" "${key}" live 5 13 36
  live_offset=$(info_field "${new_src}" replication master_repl_offset)
  (( live_offset > caught ))
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${new_src}" set "${key}:barrier" live-end)" OK 'source live barrier'
  printf 'live_source_offset\t%s\n' "${live_offset}" >> "${evidence}"
  final=$(wait_checkpoint "${new_dst}" "${next}" "${live_offset}")
  for port in "${new_dst}" "${dst}"; do
    wait_for_value "${port}" "${key}:count" 36
    wait_for_value "${port}" "${key}:barrier" live-end
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" lrange "${key}:list" 0 -1)" "${events}" 'ordered ledger after both elections'
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" get "${key}:private")" keep 'preserved target-only value'
    port_offset=$(wait_checkpoint "${port}" "${next}" "${final}")
    printf 'target_%s_checkpoint\t%s\n' "${port}" "${port_offset}" >> "${evidence}"
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" hget redis-gunyu-checkpoint-hash "${next}")" "${namespace}" 'resumed checkpoint namespace'
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" hget "${namespace}" "${next}_runid")" "${next}" 'resumed checkpoint RunID'
    markers=$(redis_auth "${DATA_PASSWORD}" "${port}" --scan --pattern 'redis-gunyu-bisync:*')
    expect_eq "${markers}" "" 'non-bisync target metadata'
  done
  replay=$(awk '/send (aof|rdb) :/ {print; exit}' "${log}")
  printf 'caught\t%s\nfinal\t%s\nfirst_replay\t%s\n' "${caught}" "${final}" "${replay}" >> "${evidence}"
  [[ "${replay}" == *"send aof : runId(${next}), offset(${frozen}),"* ]] || { echo "unexpected first replay: ${replay}" >&2; return 1; }
  expect_eq "$(info_field "${new_src}" stats sync_full)" "${full}" 'new source full syncs'
  expect_eq "$(info_field "${new_src}" stats sync_partial_ok)" "$((partial + 1))" 'new source partial syncs'
  printf 'full\t%s->%s\npartial\t%s->%s\ncount\t36\nevents\tseed offline between after-both live\nresult\tPASS\n' \
    "${full}" "${full}" "${partial}" "$((partial + 1))" >> "${evidence}"
}

echo "[1/5] building redisGunYu"
build_nonbisync_binaries "${TMP_ROOT}"

echo "[2/5] starting source and target Sentinel groups"
start_data_group source "${SRC_MASTER_PORT}" "${SRC_REPLICA_PORT}"
start_data_group target "${DST_MASTER_PORT}" "${DST_REPLICA_PORT}"
start_sentinel_group source "${SRC_MASTER_NAME}" "${SRC_MASTER_PORT}" "${SRC_SENTINEL_PORTS[@]}"
start_sentinel_group target "${DST_MASTER_NAME}" "${DST_MASTER_PORT}" "${DST_SENTINEL_PORTS[@]}"

SRC_SENTINEL_ADDRS=$(format_addrs "${SRC_SENTINEL_PORTS[@]}")
DST_SENTINEL_ADDRS=$(format_addrs "${DST_SENTINEL_PORTS[@]}")
CONF_FILE="${TMP_ROOT}/sentinel.yaml"
cat > "${CONF_FILE}" <<EOF
server:
  listen: 127.0.0.1:${HTTP_PORT}
  listenPeer: 127.0.0.1:${HTTP_PORT}
  gracefullStopTimeout: 1s
  checkRedisTypologyTicker: 1s
input:
  redis:
    addresses: [${SRC_SENTINEL_ADDRS}]
    type: sentinel
    password: ${DATA_PASSWORD}
    sentinelOptions:
      masterName: ${SRC_MASTER_NAME}
      password: ${SENTINEL_PASSWORD}
  mode: dynamic
  syncFrom: master
channel:
  storer:
    dirPath: ${TMP_ROOT}/store
    maxSize: 104857600
    logSize: 10485760
  staleCheckpointDuration: 10m
output:
  redis:
    addresses: [${DST_SENTINEL_ADDRS}]
    type: sentinel
    password: ${DATA_PASSWORD}
    sentinelOptions:
      masterName: ${DST_MASTER_NAME}
      password: ${SENTINEL_PASSWORD}
  replay:
    resumeFromBreakPoint: true
    keyExists: replace
    targetDb: -1
    replayTransaction: true
    bisyncEnabled: false
    mode: ${REPLAY_MODE}
log:
  level: info
  handler:
    stdout: true
  withCaller: false
  withFunc: false
EOF

SYNCER_PID=$(start_syncer_process "${TMP_ROOT}" "${CONF_FILE}" "${TMP_ROOT}/syncer.log")
wait_for_syncer "${HTTP_PORT}"
sleep 2

echo "[3/5] verifying initial synchronization and source failover"
redis_auth "${DATA_PASSWORD}" "${SRC_MASTER_PORT}" set sentinel:e2e:value before-failover >/dev/null
redis_auth "${DATA_PASSWORD}" "${SRC_MASTER_PORT}" incrby sentinel:e2e:counter 3 >/dev/null
redis_auth "${DATA_PASSWORD}" "${SRC_MASTER_PORT}" wait 1 5000 >/dev/null
wait_for_value "${DST_MASTER_PORT}" sentinel:e2e:counter 3

redis_auth "${SENTINEL_PASSWORD}" "${SRC_SENTINEL_PORTS[0]}" sentinel failover "${SRC_MASTER_NAME}" >/dev/null
NEW_SRC_MASTER_PORT=$(wait_for_master_change "${SRC_MASTER_NAME}" "${SRC_MASTER_PORT}" "${SRC_SENTINEL_PORTS[@]}")
wait_for_auth_ping "${DATA_PASSWORD}" "${NEW_SRC_MASTER_PORT}"
redis_auth "${DATA_PASSWORD}" "${NEW_SRC_MASTER_PORT}" set sentinel:e2e:value after-source-failover >/dev/null
redis_auth "${DATA_PASSWORD}" "${NEW_SRC_MASTER_PORT}" incrby sentinel:e2e:counter 4 >/dev/null
wait_for_value "${DST_MASTER_PORT}" sentinel:e2e:counter 7
wait_for_value "${DST_MASTER_PORT}" sentinel:e2e:value after-source-failover

echo "[4/5] verifying target failover and checkpointed replay"
redis_auth "${DATA_PASSWORD}" "${DST_MASTER_PORT}" wait 1 5000 >/dev/null
redis_auth "${SENTINEL_PASSWORD}" "${DST_SENTINEL_PORTS[0]}" sentinel failover "${DST_MASTER_NAME}" >/dev/null
NEW_DST_MASTER_PORT=$(wait_for_master_change "${DST_MASTER_NAME}" "${DST_MASTER_PORT}" "${DST_SENTINEL_PORTS[@]}")
wait_for_auth_ping "${DATA_PASSWORD}" "${NEW_DST_MASTER_PORT}"
redis_auth "${DATA_PASSWORD}" "${NEW_SRC_MASTER_PORT}" incrby sentinel:e2e:counter 5 >/dev/null
redis_auth "${DATA_PASSWORD}" "${NEW_SRC_MASTER_PORT}" set sentinel:e2e:value after-target-failover >/dev/null
wait_for_value "${NEW_DST_MASTER_PORT}" sentinel:e2e:counter 12
wait_for_value "${NEW_DST_MASTER_PORT}" sentinel:e2e:value after-target-failover

echo "[5/5] checking checkpoint and metadata invariants"
CHECKPOINT_COUNT=$(redis_auth "${DATA_PASSWORD}" "${NEW_DST_MASTER_PORT}" hlen redis-gunyu-checkpoint-hash)
if [[ "${CHECKPOINT_COUNT}" -lt 1 ]]; then
  echo "checkpoint hash is empty after Sentinel failovers" >&2
  exit 1
fi
BISYNC_COUNT=$(redis_auth "${DATA_PASSWORD}" "${NEW_DST_MASTER_PORT}" --scan --pattern 'redis-gunyu-bisync:*' | wc -l | tr -d '[:space:]')
if [[ "${BISYNC_COUNT}" != "0" ]]; then
  echo "non-bisync Sentinel run created bisync metadata" >&2
  exit 1
fi

{
  echo "source_master_before=${SRC_MASTER_PORT}"
  echo "source_master_after=${NEW_SRC_MASTER_PORT}"
  echo "target_master_before=${DST_MASTER_PORT}"
  echo "target_master_after=${NEW_DST_MASTER_PORT}"
  echo "counter=12"
  echo "checkpoint_entries=${CHECKPOINT_COUNT}"
  echo "bisync_metadata=${BISYNC_COUNT}"
	echo "replay_mode=${REPLAY_MODE}"
} > "${TMP_ROOT}/result.txt"

echo "sentinel_e2e_result=${TMP_ROOT}/result.txt"
offline_source_failover "${NEW_SRC_MASTER_PORT}" "${SRC_MASTER_PORT}" "${NEW_DST_MASTER_PORT}"
echo "offline source failover and cold restart passed (${REPLAY_MODE})"
offline_target_failover "${SRC_MASTER_PORT}" "${NEW_DST_MASTER_PORT}" "${DST_MASTER_PORT}"
echo "offline target failover and cold restart passed (${REPLAY_MODE})"
offline_both_failover source-first "${SRC_MASTER_PORT}" "${SRC_REPLICA_PORT}" "${DST_MASTER_PORT}" "${DST_REPLICA_PORT}"
offline_both_failover target-first "${SRC_REPLICA_PORT}" "${SRC_MASTER_PORT}" "${DST_REPLICA_PORT}" "${DST_MASTER_PORT}"
echo "offline source and target failovers in both orders passed (${REPLAY_MODE})"
