#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT}/tests/nonbisync/lib/test_env.sh"
source "${ROOT}/tests/lib/test_ports.sh"
require_test_commands go redis-server redis-cli curl

SCENARIOS="${SCENARIOS:-sync,pipeline}"
test_ports_derive nonbisync-category3
# Test-only hook: print the resolved listen ports and exit. The nightly runner
# uses this to learn which ports a case will use before it runs.
if [[ -n "${REDIS_GUNYU_TEST_PORTS_DUMP:-}" ]]; then
  grep -oE '\$\{?[A-Z0-9_]+:-\$\(test_port_at [0-9]+\)\}?' "$0"     | grep -oE 'test_port_at [0-9]+' | awk -v base="${TEST_PORT_OFFSET}" '{print base + $2}' | sort -nu
  exit 0
fi
case "${SCENARIOS}" in
  sync|pipeline|sync,pipeline|pipeline,sync) ;;
  *) echo "SCENARIOS must select sync and/or pipeline (got ${SCENARIOS})" >&2; exit 2 ;;
esac
SYNC_SRC_PORT="${SYNC_SRC_PORT:-$(test_port_at 0)}"
SYNC_DST_PORT="${SYNC_DST_PORT:-$(test_port_at 1)}"
SYNC_HTTP_PORT="${SYNC_HTTP_PORT:-$(test_port_at 2)}"
PIPE_SRC_PORT="${PIPE_SRC_PORT:-$(test_port_at 3)}"
PIPE_DST_PORT="${PIPE_DST_PORT:-$(test_port_at 4)}"
PIPE_HTTP_PORT="${PIPE_HTTP_PORT:-$(test_port_at 5)}"
TEST_PREFIX="${TEST_PREFIX:-nonbisync:cat3:$(date +%s)}"
SYNCER_PID=""
REDIS_PIDS=()
REDIS_SERVER_BIN="$(resolve_redis_server_bin REDIS_SERVER_BIN REDIS_DEPLOY_ROOT)"
TMP_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/redisgunyu-nonbisync-cat3.XXXXXX")
echo "artifact_root=${TMP_ROOT}"

stop_case_redis() {
  local pid
  for pid in "${REDIS_PIDS[@]:-}"; do
    stop_pid "${pid}"
  done
  REDIS_PIDS=()
}

cleanup() {
  local code=$?
  set +e
  stop_pid "${SYNCER_PID:-}"
  stop_case_redis
  if [[ "${KEEP_TMP:-0}" != "1" && "${code}" == 0 ]]; then
    rm -rf "${TMP_ROOT}"
  fi
  exit "${code}"
}
trap cleanup EXIT

redis_info_field() {
  redis-cli -e -p "$1" --raw info "$2" | awk -F: -v key="$3" '$1==key {sub("\r$", "", $2); print $2; found=1} END {if (!found) exit 1}'
}

start_case_redis() {
  local dir="${TMP_ROOT}/$1-$2" port=$2 pid
  # Only business commands should move the measured source offset between barriers.
  write_standalone_conf "${dir}" "${port}" "repl-ping-replica-period 3600"
  "${REDIS_SERVER_BIN}" "${dir}/redis.conf" --daemonize no &
  pid=$!
  REDIS_PIDS+=("${pid}")
  echo "${pid}" > "${dir}/runner.pid"
  wait_for_ping "${port}"
  expect_eq "$(redis_info_field "${port}" server process_id)" "${pid}" "Redis process on ${port}"
}

start_case_syncer() {
  local conf=$1 log=$2 port=$3
  "${TMP_ROOT}/redisGunYu" -conf "${conf}" -cmd sync > "${log}" 2>&1 &
  SYNCER_PID=$!
  echo "${SYNCER_PID}" > "${log}.pid"
  record_smoke_syncer_pid "${SYNCER_PID}"
  wait_for_syncer "${port}"
}

write_case_conf() {
  local file=$1 http=$2 src=$3 dst=$4 store=$5 mode=$6
  write_syncer_conf "${file}.template" "${http}" "127.0.0.1:${src}" standalone "127.0.0.1:${dst}" standalone "${store}" "${mode}"
  # Detect both live Redis versions instead of using the shared template's fixed version.
  sed '/^    version: /d' "${file}.template" > "${file}"
}

confirmed_offset() {
  local dst=$1 runid=$2 boundary=$3 db=${4:-0} root offset
  root=$(redis-cli -e -p "${dst}" --raw hget redis-gunyu-checkpoint-hash "${runid}")
  [[ -n "${root}" ]] || { echo "missing checkpoint for ${runid}" >&2; return 1; }
  for _ in $(seq 1 100); do
    offset=$(redis-cli -e -p "${dst}" -n "${db}" --raw hget "${root}" "${runid}_offset")
    if [[ "${offset}" =~ ^[0-9]+$ ]] && ((offset >= boundary)); then
      echo "${offset}"
      return 0
    fi
    sleep 0.1
  done
  echo "DB ${db} checkpoint ${root}/${runid}_offset=${offset} did not reach ${boundary}" >&2
  return 1
}

assert_first_replay() {
  local log=$1 kind=$2 runid=$3 offset=$4 first
  first=$(awk '/send (rdb|aof) :/ {print; exit}' "${log}")
  if [[ "${first}" != *"send ${kind} : runId(${runid}), offset(${offset}),"* ]]; then
    echo "expected first ${kind} replay from ${runid}/${offset} in ${log}; got: ${first:-<none>}" >&2
    return 1
  fi
}

run_crash_cycles() {
  local mode=$1 src=$2 dst=$3 http=$4 conf=$5 prefix=$6
  local runid full partial next_partial before after status round delta log expected=7 events='a b c d'
  runid=$(redis_info_field "${src}" replication master_replid)
  full=$(redis_info_field "${src}" stats sync_full)
  partial=$(redis_info_field "${src}" stats sync_partial_ok)
  [[ "${runid}" =~ ^[0-9a-f]{40}$ && "${full}" =~ ^[1-9][0-9]*$ && "${partial}" =~ ^[0-9]+$ ]]
  before=$(confirmed_offset "${dst}" "${runid}" "$(redis_info_field "${src}" replication master_repl_offset)")
  printf 'cycle\trunid\tconfirmed_before\tconfirmed_after\tsync_full\tpartial_before\tpartial_after\tcounter\tevents\n' > "${TMP_ROOT}/${mode}-crash.tsv"
  for round in 1 2; do
    kill -KILL "${SYNCER_PID}"
    status=0
    wait "${SYNCER_PID}" || status=$?
    expect_eq "${status}" "137" "GunYu exited from SIGKILL"
    SYNCER_PID=""
    delta=$((10 * round))
    redis_cmd standalone "${src}" incrby "${prefix}:counter" "${delta}"
    redis_cmd standalone "${src}" rpush "${prefix}:list" "offline-${round}"
    expect_eq "$(redis_call standalone "${dst}" get "${prefix}:counter")" "${expected}" "counter while GunYu is down"
    expect_eq "$(list_state standalone "${dst}" "${prefix}:list")" "${events}" "list while GunYu is down"
    expected=$((expected + delta))
    events="${events} offline-${round}"
    log="${TMP_ROOT}/${mode}.crash-${round}.log"
    start_case_syncer "${conf}" "${log}" "${http}"
    after=$(confirmed_offset "${dst}" "${runid}" "$(redis_info_field "${src}" replication master_repl_offset)")
    if ((after <= before)); then
      echo "confirmed offset did not advance after crash ${round}: ${before} -> ${after}" >&2
      return 1
    fi
    assert_first_replay "${log}" aof "${runid}" "${before}"
    expect_eq "$(redis_info_field "${src}" stats sync_full)" "${full}" "full resync count after crash ${round}"
    next_partial=$(redis_info_field "${src}" stats sync_partial_ok)
    [[ "${next_partial}" =~ ^[0-9]+$ ]] && ((next_partial > partial)) || { echo "missing partial resync after crash ${round}" >&2; return 1; }
    expect_eq "$(redis_call standalone "${dst}" get "${prefix}:counter")" "${expected}" "counter after crash ${round}"
    expect_eq "$(list_state standalone "${dst}" "${prefix}:list")" "${events}" "list after crash ${round}"
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "${round}" "${runid}" "${before}" "${after}" "${full}" "${partial}" "${next_partial}" "${expected}" "${events}" >> "${TMP_ROOT}/${mode}-crash.tsv"
    before=${after}
    partial=${next_partial}
  done
}

check_replay_values() {
  local target=$1 key=$2 evidence=$3 phase=$4 db=${7:-0} counter events
  counter=$(redis-cli -e -p "${target}" -n "${db}" --raw get "${key}:counter")
  events=$(redis-cli -e -p "${target}" -n "${db}" --raw lrange "${key}:list" 0 -1 | trim_joined_lines)
  printf '%s_counter\t%s\n%s_list\t%s\n' "${phase}" "${counter}" "${phase}" "${events}" >> "${evidence}"
  expect_eq "${counter}" "$5" "${phase} counter"
  expect_eq "${events}" "$6" "${phase} list"
}

write_resp_command() {
  local arg LC_ALL=C
  printf '*%s\r\n' "$#"
  for arg in "$@"; do
    printf '$%s\r\n%s\r\n' "${#arg}" "${arg}"
  done
}

# Write to a persistent source connection and verify the RESP2 reply.
transaction_command() {
  local fd=$1 expected=$2 line reply
  local -a lines
  shift 2
  write_resp_command "$@" >&"${fd}"
  read -r -a lines <<< "${expected}"
  for line in "${lines[@]}"; do
    IFS= read -r -t 5 reply <&"${fd}" || { echo "missing reply to $1 on fd ${fd}" >&2; return 1; }
    expect_eq "${reply%$'\r'}" "${line}" "Redis $1 on fd ${fd}"
  done
  printf '[transaction] fd=%s %s reply=%s\n' "${fd}" "$1" "${expected}"
}

run_transaction_restart() {
  local mode=$1 src=$2 dst=$3 http=$4 conf=$5 key="$6:tx"
  local evidence="${TMP_ROOT}/${mode}-transactions.tsv" log="${TMP_ROOT}/${mode}.transactions.log"
  local runid before offline recovered committed final full partial port
  runid=$(redis_info_field "${src}" replication master_replid)
  full=$(redis_info_field "${src}" stats sync_full)
  partial=$(redis_info_field "${src}" stats sync_partial_ok)
  redis-cli -e -p "${src}" set "${key}:counter" 5 >/dev/null
  redis-cli -e -p "${src}" rpush "${key}:list" seed >/dev/null
  before=$(confirmed_offset "${dst}" "${runid}" "$(redis_info_field "${src}" replication master_repl_offset)")
  printf 'runid\t%s\ncheckpoint_before\t%s\n' "${runid}" "${before}" > "${evidence}"

  # Keep this client connected until after the new GunYu process catches up.
  exec 8<>"/dev/tcp/127.0.0.1/${src}"
  transaction_command 8 '+OK' MULTI
  transaction_command 8 '+QUEUED' RPUSH "${key}:list" held-a held-b
  transaction_command 8 '+QUEUED' INCRBY "${key}:counter" 11
  transaction_command 8 '+QUEUED' SET "${key}:held" committed
  expect_eq "$(redis_info_field "${src}" replication master_repl_offset)" "${before}" "queued transaction offset"
  stop_pid "${SYNCER_PID}"
  SYNCER_PID=""

  # Two transactions on a separate client while GunYu is offline.
  {
    transaction_command 9 '+OK' MULTI
    transaction_command 9 '+QUEUED' INCRBY "${key}:counter" 1000
    transaction_command 9 '+QUEUED' SET "${key}:discarded" wrong
    transaction_command 9 '+OK' DISCARD
    expect_eq "$(redis_info_field "${src}" replication master_repl_offset)" "${before}" "discarded transaction offset"
    transaction_command 9 '+OK' MULTI
    transaction_command 9 '+QUEUED' RPUSH "${key}:list" offline-a offline-b
    transaction_command 9 '+QUEUED' INCRBY "${key}:counter" 7
    transaction_command 9 '*2 :3 :12' EXEC
  } 9<>"/dev/tcp/127.0.0.1/${src}"
  offline=$(redis_info_field "${src}" replication master_repl_offset)
  expect_eq "$(confirmed_offset "${dst}" "${runid}" "${before}")" "${before}" "checkpoint while GunYu is offline"
  check_replay_values "${src}" "${key}" "${evidence}" source_offline 12 'seed offline-a offline-b'
  check_replay_values "${dst}" "${key}" "${evidence}" target_offline 5 seed
  expect_absent "$(redis-cli -e -p "${src}" exists "${key}:held" "${key}:discarded")" "uncommitted source markers"

  start_case_syncer "${conf}" "${log}" "${http}" 8>&-
  recovered=$(confirmed_offset "${dst}" "${runid}" "${offline}")
  assert_first_replay "${log}" aof "${runid}" "${before}"
  expect_eq "$(redis_info_field "${src}" stats sync_full)" "${full}" "transaction restart full syncs"
  expect_eq "$(redis_info_field "${src}" stats sync_partial_ok)" "$((partial + 1))" "transaction restart partial sync"
  check_replay_values "${dst}" "${key}" "${evidence}" target_recovered 12 'seed offline-a offline-b'
  expect_absent "$(redis-cli -e -p "${dst}" exists "${key}:held" "${key}:discarded")" "uncommitted target markers"

  transaction_command 8 '*3 :5 :23 +OK' EXEC
  exec 8>&-
  committed=$(confirmed_offset "${dst}" "${runid}" "$(redis_info_field "${src}" replication master_repl_offset)")
  check_replay_values "${dst}" "${key}" "${evidence}" target_exec 23 'seed offline-a offline-b held-a held-b'
  redis-cli -e -p "${src}" rpush "${key}:list" live >/dev/null
  final=$(confirmed_offset "${dst}" "${runid}" "$(redis_info_field "${src}" replication master_repl_offset)")
  ((before < recovered && recovered < committed && committed < final)) || { echo "transaction offsets did not advance" >&2; return 1; }
  for port in "${src}" "${dst}"; do
    check_replay_values "${port}" "${key}" "${evidence}" "final_${port}" 23 'seed offline-a offline-b held-a held-b live'
    expect_eq "$(redis-cli -e -p "${port}" --raw get "${key}:held")" committed "committed marker on ${port}"
    expect_absent "$(redis-cli -e -p "${port}" exists "${key}:discarded")" "discarded marker on ${port}"
  done
  printf 'offline_source_offset\t%s\ncheckpoint_recovered\t%s\ncheckpoint_exec\t%s\ncheckpoint_live\t%s\nsync_full\t%s\nsync_partial_ok\t%s->%s\n' \
    "${offline}" "${recovered}" "${committed}" "${final}" "${full}" "${partial}" "$((partial + 1))" >> "${evidence}"
  echo "[category3] MULTI/EXEC across GunYu restart passed (${mode})"
}

run_backlog_gap() {
  local mode=$1 src=$2 dst=$3 http=$4 conf=$5 key="$6:gap"
  local id before expired_through oldest snapshot resumed final full rejected rejected_after partial partial_after payload log
  local evidence="${TMP_ROOT}/${mode}-backlog.tsv"
  id=$(redis_info_field "${src}" replication master_replid)
  redis-cli -e -p "${src}" config set repl-backlog-size 16384 >/dev/null
  redis-cli -e -p "${src}" mset "${key}:counter" 3 "${key}:deleted" old >/dev/null
  redis-cli -e -p "${src}" rpush "${key}:list" seed >/dev/null
  before=$(confirmed_offset "${dst}" "${id}" "$(redis_info_field "${src}" replication master_repl_offset)")
  expect_eq "$(redis_call standalone "${dst}" get "${key}:deleted")" old "key before offline delete"
  full=$(redis_info_field "${src}" stats sync_full)
  rejected=$(redis_info_field "${src}" stats sync_partial_err)

  stop_pid "${SYNCER_PID}"
  SYNCER_PID=""
  redis-cli -e -p "${src}" incrby "${key}:counter" 7 >/dev/null
  redis-cli -e -p "${src}" rpush "${key}:list" offline >/dev/null
  expect_eq "$(redis-cli -e -p "${src}" del "${key}:deleted")" 1 "offline delete"
  expired_through=$(redis_info_field "${src}" replication master_repl_offset)
  # Overwrite one disposable key to evict the offline mutations from Redis's
  # replication backlog without leaving a large object set in the snapshot.
  printf -v payload '%16384s' x
  for _ in $(seq 1 32); do
    redis-cli -e -p "${src}" set "${key}:padding" "${payload}" >/dev/null
  done
  redis-cli -e -p "${src}" del "${key}:padding" >/dev/null
  oldest=$(redis_info_field "${src}" replication repl_backlog_first_byte_offset)
  snapshot=$(redis_info_field "${src}" replication master_repl_offset)
  printf 'run_id\t%s\ncheckpoint_before\t%s\noffline_mutations_end\t%s\nbacklog_first\t%s\nsnapshot_offset\t%s\n' \
    "${id}" "${before}" "${expired_through}" "${oldest}" "${snapshot}" > "${evidence}"
  if ((oldest <= expired_through || expired_through <= before)); then
    echo "offline mutations still accessible from ${id}/${before}: see ${evidence}" >&2
    return 1
  fi
  check_replay_values "${dst}" "${key}" "${evidence}" offline 3 seed
  log="${TMP_ROOT}/${mode}.backlog-full.log"
  start_case_syncer "${conf}" "${log}" "${http}"
  wait_for_log_pattern "${log}" 'sync rdb done' 30
  assert_first_replay "${log}" rdb "${id}" "${snapshot}"
  expect_eq "$(confirmed_offset "${dst}" "${id}" "${snapshot}")" "${snapshot}" "checkpoint after RDB"
  expect_eq "$(redis_info_field "${src}" stats sync_full)" "$((full + 1))" "one new full PSYNC"
  rejected_after=$(redis_info_field "${src}" stats sync_partial_err)
  if ((rejected_after <= rejected)); then
    echo "expected Redis to reject the stale offset: ${rejected} -> ${rejected_after}" >&2
    return 1
  fi
  check_replay_values "${dst}" "${key}" "${evidence}" rdb 10 'seed offline'
  # Automatic full sync replays RDB entries without flushing absent target keys.
  expect_eq "$(redis_call standalone "${dst}" get "${key}:deleted")" old "source deletion absent from snapshot"
  expect_eq "$(redis_call standalone "${dst}" get "nonbisync:cat3:isolated:${mode}")" target-only "target-owned key after fallback"
  redis-cli -e -p "${src}" rpush "${key}:list" live >/dev/null
  resumed=$(confirmed_offset "${dst}" "${id}" "$(redis_info_field "${src}" replication master_repl_offset)")
  expect_eq "$(list_state standalone "${dst}" "${key}:list")" 'seed offline live' "AOF after full sync"
  partial=$(redis_info_field "${src}" stats sync_partial_ok)

  stop_pid "${SYNCER_PID}"
  SYNCER_PID=""
  redis-cli -e -p "${src}" incrby "${key}:counter" 4 >/dev/null
  redis-cli -e -p "${src}" rpush "${key}:list" restarted >/dev/null
  log="${TMP_ROOT}/${mode}.backlog-partial.log"
  start_case_syncer "${conf}" "${log}" "${http}"
  final=$(confirmed_offset "${dst}" "${id}" "$(redis_info_field "${src}" replication master_repl_offset)")
  assert_first_replay "${log}" aof "${id}" "${resumed}"
  partial_after=$(redis_info_field "${src}" stats sync_partial_ok)
  expect_eq "$(redis_info_field "${src}" stats sync_full)" "$((full + 1))" "no further full PSYNC"
  expect_eq "${partial_after}" "$((partial + 1))" "cold restart partial PSYNC"
  check_replay_values "${dst}" "${key}" "${evidence}" partial 14 'seed offline live restarted'
  printf 'resumed_checkpoint\t%s\nfinal_checkpoint\t%s\nsync_full\t%s->%s\npartial_err\t%s->%s\nsubsequent_partial_ok\t%s->%s\n' \
    "${resumed}" "${final}" "${full}" "$((full + 1))" "${rejected}" "${rejected_after}" "${partial}" "${partial_after}" >> "${evidence}"
  echo "[category3] backlog gap and subsequent partial recovery passed (${mode})"
}

run_empty_store_resume() {
  local mode=$1 src=$2 dst=$3 http=$4 key="$5:replacement"
  local fresh=$6 evidence="${TMP_ROOT}/${mode}-replacement.tsv"
  local runid namespace before oldest backlog_end recovered final full partial rejected
  runid=$(redis_info_field "${src}" replication master_replid)
  redis-cli -e -p "${src}" mset "${key}:counter" 5 "${key}:deleted" old >/dev/null
  redis-cli -e -p "${src}" rpush "${key}:list" seed >/dev/null
  before=$(confirmed_offset "${dst}" "${runid}" "$(redis_info_field "${src}" replication master_repl_offset)")
  namespace=$(redis-cli -e -p "${dst}" --raw hget redis-gunyu-checkpoint-hash "${runid}")
  expect_eq "$(redis-cli -e -p "${dst}" --raw get "${key}:deleted")" old "pre-replacement key"
  full=$(redis_info_field "${src}" stats sync_full)
  partial=$(redis_info_field "${src}" stats sync_partial_ok)
  rejected=$(redis_info_field "${src}" stats sync_partial_err)
  stop_pid "${SYNCER_PID}"
  SYNCER_PID=""

  redis-cli -e -p "${src}" incrby "${key}:counter" 11 >/dev/null
  redis-cli -e -p "${src}" rpush "${key}:list" offline-a offline-b >/dev/null
  expect_eq "$(redis-cli -e -p "${src}" del "${key}:deleted")" 1 "queued delete"
  oldest=$(redis_info_field "${src}" replication repl_backlog_first_byte_offset)
  backlog_end=$(redis_info_field "${src}" replication master_repl_offset)
  printf 'runid\t%s\nnamespace\t%s\ncheckpoint_before\t%s\nbacklog_first\t%s\nbacklog_end\t%s\n' \
    "${runid}" "${namespace}" "${before}" "${oldest}" "${backlog_end}" > "${evidence}"
  ((oldest > 0 && oldest <= before + 1 && before < backlog_end)) || { echo "required backlog not retained: ${evidence}" >&2; return 1; }
  expect_eq "$(redis-cli -e -p "${dst}" --raw hget "${namespace}" "${runid}_offset")" "${before}" "checkpoint while offline"
  check_replay_values "${dst}" "${key}" "${evidence}" offline 5 seed
  expect_eq "$(redis-cli -e -p "${dst}" exists "${key}:deleted")" 1 "offline delete still queued"

  # A replacement host gets the same endpoints and replay settings, but only
  # the target checkpoint and source backlog can provide the missing history.
  mkdir "${fresh}-store"
  write_case_conf "${fresh}.yaml" "${http}" "${src}" "${dst}" "${fresh}-store" "${mode}"
  start_case_syncer "${fresh}.yaml" "${fresh}.log" "${http}"
  recovered=$(confirmed_offset "${dst}" "${runid}" "${backlog_end}")
  assert_first_replay "${fresh}.log" aof "${runid}" "${before}"
  [[ -s "${fresh}-store/${runid}/${before}.aof" ]] || { echo "replacement store lacks resumed AOF" >&2; return 1; }
  check_replay_values "${dst}" "${key}" "${evidence}" recovered 16 'seed offline-a offline-b'
  expect_absent "$(redis-cli -e -p "${dst}" exists "${key}:deleted")" "recovered offline delete"

  redis-cli -e -p "${src}" incrby "${key}:counter" 7 >/dev/null
  redis-cli -e -p "${src}" rpush "${key}:list" live >/dev/null
  final=$(confirmed_offset "${dst}" "${runid}" "$(redis_info_field "${src}" replication master_repl_offset)")
  ((final > recovered)) || { echo "replacement checkpoint stayed at ${recovered}" >&2; return 1; }
  check_replay_values "${dst}" "${key}" "${evidence}" live 23 'seed offline-a offline-b live'
  expect_eq "$(redis-cli -e -p "${dst}" --raw hget redis-gunyu-checkpoint-hash "${runid}")" "${namespace}" "replacement namespace"
  expect_eq "$(redis_info_field "${src}" stats sync_full)" "${full}" "full syncs on store replacement"
  expect_eq "$(redis_info_field "${src}" stats sync_partial_err)" "${rejected}" "rejected partial syncs on store replacement"
  expect_eq "$(redis_info_field "${src}" stats sync_partial_ok)" "$((partial + 1))" "accepted partial sync on store replacement"
  printf 'recovered_checkpoint\t%s\nfinal_checkpoint\t%s\nsync_full\t%s\nsync_partial_err\t%s\nsync_partial_ok\t%s->%s\n' \
    "${recovered}" "${final}" "${full}" "${rejected}" "${partial}" "$((partial + 1))" >> "${evidence}"
  echo "[category3] target checkpoint recovery into an empty store passed (${mode})"
}

run_multidb_restart() {
  local mode=$1 src=$2 dst=$3 http=$4 conf=$5 key="$6:multidb"
  local evidence="${TMP_ROOT}/${mode}-multidb.tsv" log="${TMP_ROOT}/${mode}.multidb.log"
  local id namespace zero before after_first command_bytes full partial recovered final handshake port
  id=$(redis_info_field "${src}" replication master_replid)
  namespace=$(redis-cli -e -p "${dst}" --raw HGET redis-gunyu-checkpoint-hash "${id}")
  full=$(redis_info_field "${src}" stats sync_full)
  partial=$(redis_info_field "${src}" stats sync_partial_ok)
  printf 'runid\t%s\nnamespace\t%s\n' "${id}" "${namespace}" > "${evidence}"

  # Pin one writer to DB 10 across the shutdown. The first replayed command
  # must get its database from the checkpoint when the source omits SELECT.
  exec 8<>"/dev/tcp/127.0.0.1/${src}"
  transaction_command 8 ':2' INCRBY "${key}:counter" 2
  transaction_command 8 ':1' RPUSH "${key}:list" zero
  zero=$(confirmed_offset "${dst}" "${id}" "$(redis_info_field "${src}" replication master_repl_offset)")
  transaction_command 8 '+OK' SELECT 10
  transaction_command 8 ':10' INCRBY "${key}:counter" 10
  transaction_command 8 ':1' RPUSH "${key}:list" ten
  before=$(confirmed_offset "${dst}" "${id}" "$(redis_info_field "${src}" replication master_repl_offset)" 10)
  ((zero < before)) || { echo "DB 10 needs the newest checkpoint" >&2; return 1; }
  stop_pid "${SYNCER_PID}"
  SYNCER_PID=""

  transaction_command 8 ':17' INCRBY "${key}:counter" 7
  after_first=$(redis_info_field "${src}" replication master_repl_offset)
  command_bytes=$(write_resp_command INCRBY "${key}:counter" 7 | wc -c)
  printf 'db0_before\t%s\ndb10_before\t%s\nfirst_offset\t%s\nfirst_incrby_bytes\t%d\n' \
    "${zero}" "${before}" "${after_first}" "${command_bytes}" >> "${evidence}"
  expect_eq "$((after_first - before))" "$((command_bytes))" "first offline INCRBY without SELECT"
  transaction_command 8 ':2' RPUSH "${key}:list" first
  transaction_command 8 '+OK' SELECT 0
  transaction_command 8 ':5' INCRBY "${key}:counter" 3
  transaction_command 8 ':2' RPUSH "${key}:list" middle
  transaction_command 8 '+OK' SELECT 10
  transaction_command 8 ':28' INCRBY "${key}:counter" 11
  transaction_command 8 ':3' RPUSH "${key}:list" last
  exec 8>&-
  check_replay_values "${dst}" "${key}" "${evidence}" "offline_target_db0" 2 zero 0
  check_replay_values "${dst}" "${key}" "${evidence}" "offline_target_db10" 10 ten 10
  expect_eq "$(confirmed_offset "${dst}" "${id}" "${before}" 10)" "${before}" "frozen DB 10 checkpoint"

  start_case_syncer "${conf}" "${log}" "${http}"
  recovered=$(confirmed_offset "${dst}" "${id}" "$(redis_info_field "${src}" replication master_repl_offset)" 10)
  assert_first_replay "${log}" aof "${id}" "${before}"
  handshake=$(awk '/psync : runId\(/ {print; exit}' "${log}")
  printf 'handshake\t%s\n' "${handshake}" >> "${evidence}"
  [[ "${handshake}" == *"output({10 ${id} ${before}})"* ]] || { echo "expected resume from DB 10: ${handshake}" >&2; return 1; }
  check_replay_values "${dst}" "${key}" "${evidence}" "recovered_db0" 5 'zero middle' 0
  check_replay_values "${dst}" "${key}" "${evidence}" "recovered_db10" 28 'ten first last' 10
  redis-cli -e -p "${src}" RPUSH "${key}:list" live >/dev/null
  final=$(confirmed_offset "${dst}" "${id}" "$(redis_info_field "${src}" replication master_repl_offset)")
  ((before < recovered && recovered < final)) || { echo "multidb checkpoint did not advance" >&2; return 1; }
  for port in "${src}" "${dst}"; do
    check_replay_values "${port}" "${key}" "${evidence}" "final_${port}_db0" 5 'zero middle live' 0
    check_replay_values "${port}" "${key}" "${evidence}" "final_${port}_db10" 28 'ten first last' 10
  done
  expect_eq "$(redis-cli -e -p "${dst}" --raw HGET redis-gunyu-checkpoint-hash "${id}")" "${namespace}" "multidb namespace"
  expect_eq "$(redis-cli -e -p "${dst}" -n 10 --scan --pattern 'redis-gunyu-bisync:*')" "" "DB 10 bisync metadata"
  expect_eq "$(redis_info_field "${src}" stats sync_full)" "${full}" "multidb full sync count"
  expect_eq "$(redis_info_field "${src}" stats sync_partial_ok)" "$((partial + 1))" "multidb partial sync count"
  printf 'db10_recovered\t%s\ndb0_live\t%s\nsync_full\t%s\nsync_partial_ok\t%s->%s\n' \
    "${recovered}" "${final}" "${full}" "${partial}" "$((partial + 1))" >> "${evidence}"
  echo "[category3] multi-DB checkpoint and replay after process restart passed (${mode})"
}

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
      redis_cmd standalone "${port}" set "$(key_name "${prefix}" "string")" "s1"
      redis_cmd standalone "${port}" incrby "$(key_name "${prefix}" "counter")" 3
      redis_cmd standalone "${port}" sadd "$(key_name "${prefix}" "set")" red blue
      redis_cmd standalone "${port}" hset "$(key_name "${prefix}" "hash")" f1 v1
      redis_cmd standalone "${port}" rpush "$(key_name "${prefix}" "list")" a b
      redis_cmd standalone "${port}" zadd "$(key_name "${prefix}" "zset")" 1 one
      ;;
    2)
      redis_cmd standalone "${port}" set "$(key_name "${prefix}" "string")" "s2"
      redis_cmd standalone "${port}" incrby "$(key_name "${prefix}" "counter")" 4
      redis_cmd standalone "${port}" sadd "$(key_name "${prefix}" "set")" green
      redis_cmd standalone "${port}" hset "$(key_name "${prefix}" "hash")" f2 v2
      redis_cmd standalone "${port}" rpush "$(key_name "${prefix}" "list")" c d
      redis_cmd standalone "${port}" zadd "$(key_name "${prefix}" "zset")" 2 two
      redis_cmd standalone "${port}" set "$(key_name "${prefix}" "delete-me")" "gone"
      redis_cmd standalone "${port}" del "$(key_name "${prefix}" "delete-me")"
      ;;
  esac
}

assert_expected_state() {
  local port=$1
  local prefix=$2

  expect_eq "$(redis_call standalone "${port}" get "$(key_name "${prefix}" "string")")" "s2" "$(key_name "${prefix}" "string")"
  expect_eq "$(redis_call standalone "${port}" get "$(key_name "${prefix}" "counter")")" "7" "$(key_name "${prefix}" "counter")"
  expect_eq "$(set_state standalone "${port}" "$(key_name "${prefix}" "set")")" "blue green red" "$(key_name "${prefix}" "set")"
  expect_eq "$(hash_state standalone "${port}" "$(key_name "${prefix}" "hash")")" "f1=v1|f2=v2" "$(key_name "${prefix}" "hash")"
  expect_eq "$(list_state standalone "${port}" "$(key_name "${prefix}" "list")")" "a b c d" "$(key_name "${prefix}" "list")"
  expect_eq "$(zset_state standalone "${port}" "$(key_name "${prefix}" "zset")")" "one=1|two=2" "$(key_name "${prefix}" "zset")"
  expect_absent "$(redis_call standalone "${port}" exists "$(key_name "${prefix}" "delete-me")")" "$(key_name "${prefix}" "delete-me")"
}

run_scenario() {
  local name=$1
  local mode=$2
  local src_port dst_port http_port port prefix conf_file

  if [[ "${mode}" == "sync" ]]; then
    src_port=${SYNC_SRC_PORT}
    dst_port=${SYNC_DST_PORT}
    http_port=${SYNC_HTTP_PORT}
  else
    src_port=${PIPE_SRC_PORT}
    dst_port=${PIPE_DST_PORT}
    http_port=${PIPE_HTTP_PORT}
  fi

  prefix="${TEST_PREFIX}:${name}"
  echo "[category3] scenario=${name} mode=${mode}"

  for port in "${src_port}" "${dst_port}" "${http_port}"; do
    if port_is_open "${port}"; then
      echo "test port ${port} already in use" >&2
      return 1
    fi
  done
  start_case_redis "${name}-src" "${src_port}"
  start_case_redis "${name}-dst" "${dst_port}"

  conf_file="${TMP_ROOT}/${name}.yaml"
  write_case_conf "${conf_file}" "${http_port}" "${src_port}" "${dst_port}" "${TMP_ROOT}/${name}-store" "${mode}"
  start_case_syncer "${conf_file}" "${TMP_ROOT}/${name}.log" "${http_port}"
  sleep 2

  write_phase "${src_port}" "${prefix}" 1
  wait_for_standalone_equal "${src_port}" "${dst_port}" "${prefix}:*" "${TMP_ROOT}"

  stop_pid "${SYNCER_PID}"
  SYNCER_PID=""

  write_phase "${src_port}" "${prefix}" 2
  write_bulk_dataset standalone "${src_port}" "${prefix}" "offline"
  redis_cmd standalone "${dst_port}" set "nonbisync:cat3:isolated:${name}" "target-only"

  start_case_syncer "${conf_file}" "${TMP_ROOT}/${name}.restart.log" "${http_port}"
  sleep 2

  wait_for_standalone_equal "${src_port}" "${dst_port}" "${prefix}:*" "${TMP_ROOT}"

  assert_expected_state "${dst_port}" "${prefix}"
  assert_min_key_count_standalone "${dst_port}" "${prefix}:*" "$(bulk_dataset_min_keys)"
  expect_absent "$(redis_call standalone "${src_port}" exists "nonbisync:cat3:isolated:${name}")" "isolated target key on source"
  run_crash_cycles "${mode}" "${src_port}" "${dst_port}" "${http_port}" "${conf_file}" "${prefix}"
  run_transaction_restart "${mode}" "${src_port}" "${dst_port}" "${http_port}" "${conf_file}" "${prefix}"
  run_backlog_gap "${mode}" "${src_port}" "${dst_port}" "${http_port}" "${conf_file}" "${prefix}"
  local replacement="${TMP_ROOT}/${mode}-replacement"
  run_empty_store_resume "${mode}" "${src_port}" "${dst_port}" "${http_port}" "${prefix}" "${replacement}"
  run_multidb_restart "${mode}" "${src_port}" "${dst_port}" "${http_port}" "${replacement}.yaml" "${prefix}"
  assert_no_bisync_metadata_standalone "${dst_port}"
  assert_checkpoint_signals_standalone "${dst_port}"
  assert_log_has_no_bisync_markers "${TMP_ROOT}/${name}.log"
  assert_log_has_no_bisync_markers "${TMP_ROOT}/${name}.restart.log"

  stop_pid "${SYNCER_PID}"
  SYNCER_PID=""
  stop_case_redis

  echo "prefix=${prefix}"
  echo "restart_log=${TMP_ROOT}/${name}.restart.log"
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
