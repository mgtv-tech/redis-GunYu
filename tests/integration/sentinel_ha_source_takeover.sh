# H22 runs after the competition writer has stopped. B owns the input and A is down.
ha_info() {
  redis_auth "${DATA_PASSWORD}" "$1" info "$2" | awk -F: -v k="$3" '$1==k {sub(/\r$/, "", $2); print $2; found=1} END {if (!found) exit 1}'
}

ha_checkpoint() {
  local target=$1 id=$2 minimum=$3 ns stored offset
  for _ in $(seq 1 100); do
    ns=$(redis_auth "${DATA_PASSWORD}" "${target}" hget redis-gunyu-checkpoint-hash "${id}")
    if [[ -n "${ns}" ]]; then
      stored=$(redis_auth "${DATA_PASSWORD}" "${target}" hget "${ns}" "${id}_runid")
      offset=$(redis_auth "${DATA_PASSWORD}" "${target}" hget "${ns}" "${id}_offset")
      if [[ "${stored}" == "${id}" && "${offset}" =~ ^[0-9]+$ ]] && ((offset >= minimum)); then
        echo "${offset}"
        return
      fi
    fi
    sleep 0.1
  done
  echo "missing checkpoint >= ${minimum} for ${id} on ${target}: ${ns:-none} ${stored:-none} ${offset:-none}" >&2
  return 1
}

wait_ha_role() {
  local http=$1 source=$2 role=$3 state=$4 status
  for _ in $(seq 1 200); do
    status=$(curl -fsS --max-time 2 "http://127.0.0.1:${http}/syncer/status" 2>/dev/null || true)
    if [[ -n "${status}" ]] && python3 -c '
import json, sys
rows = json.load(sys.stdin)
sys.exit(len(rows) != 1 or [rows[0][k] for k in ("Input", "Role", "State")] != sys.argv[1:])
' "127.0.0.1:${source}" "${role}" "${state}" <<< "${status}"; then
      printf 'role\t%s\t%s\n' "${http}" "${status}"
      return
    fi
    sleep 0.15
  done
  echo "GunYu ${http} expected ${source}/${role}/${state}, observed ${status:-unavailable}" >&2
  return 1
}

run_paused_takeover() {
  local old=$1 eligible=$2 target=$3 key=sentinel:ha:h22
  local log="${TMP_ROOT}/h22-a-rejoin.log" id successor seed_end frozen live_end final fork first last full partial line
  wait_for_sentinel_group_ready "${SRC_MASTER_NAME}" "${old}" "${SRC_SENTINEL_PORTS[@]}"
  wait_for_replica_up "${eligible}"
  wait_ha_role "${HTTP_PORT_B}" "${old}" leader run
  SYNCER_PID_A=$(start_syncer_process "${TMP_ROOT}" "${TMP_ROOT}/sentinel-a.yaml" "${log}")
  printf 'restarted_A\t%s\nincumbent_B\t%s\n' "${SYNCER_PID_A}" "${SYNCER_PID_B}"
  wait_ha_role "${HTTP_PORT}" "${old}" follower pause
  id=$(ha_info "${old}" replication master_replid)
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" rpush "${key}:events" seed)" 1 'seed event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" incrby "${key}:counter" 5)" 5 'seed counter'
  seed_end=$(ha_info "${old}" replication master_repl_offset)
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" set "${key}:barrier" seeded)" OK 'seed barrier'
  wait_for_value "${target}" "${key}:barrier" seeded
  frozen=$(ha_checkpoint "${target}" "${id}" "${seed_end}")
  # A is still paused when the incumbent disappears, creating a real replay gap.
  [[ "$(ps -p "${SYNCER_PID_B}" -o command=)" == *"${TMP_ROOT}/redisGunYu -conf ${TMP_ROOT}/sentinel-b.yaml -cmd sync"* ]]
  kill -KILL "${SYNCER_PID_B}"
  wait_for_pid_exit "${SYNCER_PID_B}" 15
  SYNCER_PID_B=""
  wait_ha_role "${HTTP_PORT}" "${old}" leader pause
  frozen=$(ha_checkpoint "${target}" "${id}" "${frozen}")
  printf 'old_master\t%s\nold_runid\t%s\nfrozen\t%s\n' "${old}" "${id}" "${frozen}"

  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" rpush "${key}:events" old-primary)" 2 'old master event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${old}" incrby "${key}:counter" 7)" 12 'old master counter'
  wait_for_value "${eligible}" "${key}:counter" 12
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" lrange "${key}:events" 0 -1)" $'seed\nold-primary' 'candidate-confirmed writes'
  expect_eq "$(redis_auth "${SENTINEL_PASSWORD}" "${SRC_SENTINEL_PORTS[0]}" sentinel failover "${SRC_MASTER_NAME}")" OK 'Sentinel promotion'
  expect_eq "$(wait_for_master_change "${SRC_SENTINEL_PORTS[0]}" "${SRC_MASTER_NAME}" "${old}")" "${eligible}" 'actual promoted replica'
  wait_for_sentinel_group_ready "${SRC_MASTER_NAME}" "${eligible}" "${SRC_SENTINEL_PORTS[@]}"
  wait_for_replica_up "${old}"
  wait_ha_role "${HTTP_PORT}" "${eligible}" leader pause
  successor=$(ha_info "${eligible}" replication master_replid)
  expect_eq "$(ha_info "${eligible}" replication master_replid2)" "${id}" 'promoted master retains prior history'
  [[ "${successor}" =~ ^[[:xdigit:]]{40}$ && "${successor}" != "${id}" ]]
  fork=$(ha_info "${eligible}" replication second_repl_offset)
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" rpush "${key}:events" new-primary)" 3 'new master event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" incrby "${key}:counter" 11)" 23 'new master counter'
  first=$(ha_info "${eligible}" replication repl_backlog_first_byte_offset)
  last=$(ha_info "${eligible}" replication master_repl_offset)
  printf 'new_master\t%s\nnew_runid\t%s\nbacklog\t%s..%s\nfork\t%s\n' "${eligible}" "${successor}" "${first}" "${last}" "${fork}"
  (( first > 0 && first <= frozen + 1 && frozen < last && frozen + 1 <= fork )) || { echo "no resumable history at ${frozen}" >&2; return 1; }
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${target}" get "${key}:counter")" 5 'target count before explicit resume'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${target}" lrange "${key}:events" 0 -1)" seed 'target events before explicit resume'
  expect_eq "$(ha_checkpoint "${target}" "${id}" "${frozen}")" "${frozen}" 'frozen checkpoint after promotion'
  full=$(ha_info "${eligible}" stats sync_full)
  partial=$(ha_info "${eligible}" stats sync_partial_ok)

  curl -sf -XPOST "http://127.0.0.1:${HTTP_PORT}/syncer/resume?inputs=127.0.0.1:${eligible}" >/dev/null
  wait_for_value "${target}" "${key}:counter" 23
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" rpush "${key}:events" live)" 4 'live event'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" incrby "${key}:counter" 13)" 36 'live counter'
  live_end=$(ha_info "${eligible}" replication master_repl_offset)
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" set "${key}:barrier" live)" OK 'live barrier'
  wait_for_value "${target}" "${key}:barrier" live
  wait_for_value "${target}" "${key}:counter" 36
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${target}" lrange "${key}:events" 0 -1)" $'seed\nold-primary\nnew-primary\nlive' 'final ordered ledger'
  final=$(ha_checkpoint "${target}" "${successor}" "${live_end}")
  printf 'seed_end\t%s\nlive_end\t%s\n' "${seed_end}" "${live_end}"
  line=$(awk '/send (rdb|aof) :/ {print; exit}' "${log}")
  printf 'first_replay\t%s\nfinal_offset\t%s\ncounter\t36\nevents\tseed,old-primary,new-primary,live\n' "${line}" "${final}"
  [[ "${line}" == *"send aof : runId(${successor}), offset(${frozen}),"* ]] || { echo "expected first AOF at ${frozen}: ${line}" >&2; return 1; }
  expect_eq "$(ha_info "${eligible}" stats sync_full)" "${full}" 'full syncs on promoted master'
  expect_eq "$(ha_info "${eligible}" stats sync_partial_ok)" "$((partial + 1))" 'partial syncs on promoted master'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${target}" --scan --pattern 'redis-gunyu-bisync:*')" "" 'ordinary target metadata'
  printf 'full\t%s->%s\npartial\t%s->%s\nH22-PASS\t%s\n' "${full}" "${full}" "${partial}" "$((partial + 1))" "${REPLAY_MODE}"
}

ha_event() {
  local source=$1 key=$2 name=$3 length=$4 increment=$5 total=$6
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${source}" rpush "${key}:events" "${name}")" "${length}" "event ${name}"
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${source}" incrby "${key}:counter" "${increment}")" "${total}" "counter after ${name}"
}

ha_timestamp() {
  printf '%s\t%s\n' "$1" "$(python3 -c 'import time; print(time.time_ns())')"
}

# H25 submits the target promotion and signals the incumbent before waiting
# for either election. The snapshots record the roles actually observed.
run_target_handover() {
  local src=$1 old=$2 eligible=$3 key=sentinel:ha:h25 log="${TMP_ROOT}/h25-b-rejoin.log"
  local id ns seed_end frozen promoted first last live_end final port full partial replay b_status
  local events=$'served-by-a\nbefore-request\nowner-exiting\nafter-promotion\nlive'
  wait_for_sentinel_group_ready "${DST_MASTER_NAME}" "${old}" "${DST_SENTINEL_PORTS[@]}"
  wait_for_replica_up "${eligible}"
  expect_eq "$(ha_info "${eligible}" replication master_port)" "${old}" 'target candidate upstream'
  wait_ha_role "${HTTP_PORT}" "${src}" leader run
  SYNCER_PID_B=$(start_syncer_process "${TMP_ROOT}" "${TMP_ROOT}/sentinel-b.yaml" "${log}")
  printf 'rejoined_B\t%s\nretiring_A\t%s\n' "${SYNCER_PID_B}" "${SYNCER_PID_A}"
  wait_ha_role "${HTTP_PORT_B}" "${src}" follower pause
  id=$(ha_info "${src}" replication master_replid)
  ha_event "${src}" "${key}" served-by-a 1 2 2
  seed_end=$(ha_info "${src}" replication master_repl_offset)
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" set "${key}:barrier" seed)" OK 'seed barrier'
  wait_for_value "${eligible}" "${key}:barrier" seed
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" get "${key}:counter")" 2 'candidate seed count'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" lrange "${key}:events" 0 -1)" served-by-a 'candidate seed list'
  frozen=$(ha_checkpoint "${eligible}" "${id}" "${seed_end}")
  curl -sf -XPOST "http://127.0.0.1:${HTTP_PORT}/syncer/pause?inputs=127.0.0.1:${src}" >/dev/null
  wait_ha_role "${HTTP_PORT}" "${src}" leader pause
  frozen=$(ha_checkpoint "${old}" "${id}" "${frozen}")
  expect_eq "$(ha_checkpoint "${eligible}" "${id}" "${frozen}")" "${frozen}" 'candidate confirmed exact checkpoint'
  ns=$(redis_auth "${DATA_PASSWORD}" "${old}" hget redis-gunyu-checkpoint-hash "${id}")
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" hget redis-gunyu-checkpoint-hash "${id}")" "${ns}" 'candidate confirmed namespace'
  printf 'source_runid\t%s\nnamespace\t%s\nseed_end\t%s\nfrozen\t%s\nold_master\t%s\ncandidate\t%s\n' "${id}" "${ns}" "${seed_end}" "${frozen}" "${old}" "${eligible}"

  ha_event "${src}" "${key}" before-request 2 3 5
  full=$(ha_info "${src}" stats sync_full)
  partial=$(ha_info "${src}" stats sync_partial_ok)
  [[ "$(ps -p "${SYNCER_PID_A}" -o command=)" == *"${TMP_ROOT}/redisGunYu -conf ${TMP_ROOT}/sentinel-a.yaml -cmd sync"* ]]
  ha_timestamp failover_request_ns
  expect_eq "$(redis_auth "${SENTINEL_PASSWORD}" "${DST_SENTINEL_PORTS[0]}" sentinel failover "${DST_MASTER_NAME}")" OK 'target failover accepted'
  kill -TERM "${SYNCER_PID_A}"
  ha_timestamp owner_signalled_ns
  b_status=$(curl -fsS --max-time 2 "http://127.0.0.1:${HTTP_PORT_B}/syncer/status" 2>/dev/null || true)
  printf 'after_signal\tcandidate=%s\tstandby=%s\n' "$(ha_info "${eligible}" replication role)" "${b_status:-unavailable}"
  ha_event "${src}" "${key}" owner-exiting 3 7 12
  wait_for_pid_exit "${SYNCER_PID_A}" 15
  SYNCER_PID_A=""
  promoted=$(wait_for_master_change "${DST_SENTINEL_PORTS[0]}" "${DST_MASTER_NAME}" "${old}")
  expect_eq "${promoted}" "${eligible}" 'new target master'
  wait_for_sentinel_group_ready "${DST_MASTER_NAME}" "${eligible}" "${DST_SENTINEL_PORTS[@]}"
  expect_eq "$(ha_info "${eligible}" replication role)" master 'actual role of new target'
  ha_timestamp target_confirmed_ns
  wait_ha_role "${HTTP_PORT_B}" "${src}" leader pause
  ha_timestamp gunyu_confirmed_ns
  ha_event "${src}" "${key}" after-promotion 4 11 23
  expect_eq "$(ha_checkpoint "${eligible}" "${id}" "${frozen}")" "${frozen}" 'checkpoint on elected target'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" get "${key}:counter")" 2 'held count on new target'
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${eligible}" lrange "${key}:events" 0 -1)" served-by-a 'held events on new target'
  expect_eq "$(ha_info "${src}" replication master_replid)" "${id}" 'unchanged source history'
  first=$(ha_info "${src}" replication repl_backlog_first_byte_offset)
  last=$(ha_info "${src}" replication master_repl_offset)
  printf 'backlog\t%s..%s\n' "${first}" "${last}"
  (( first > 0 && first <= frozen + 1 && frozen < last )) || { echo "missing source backlog at ${frozen}" >&2; return 1; }

  curl -sf -XPOST "http://127.0.0.1:${HTTP_PORT_B}/syncer/resume?inputs=127.0.0.1:${src}" >/dev/null
  wait_for_value "${eligible}" "${key}:counter" 23
  ha_event "${src}" "${key}" live 5 13 36
  live_end=$(ha_info "${src}" replication master_repl_offset)
  expect_eq "$(redis_auth "${DATA_PASSWORD}" "${src}" set "${key}:barrier" live)" OK 'live barrier'
  wait_for_replica_up "${old}"
  expect_eq "$(ha_info "${old}" replication master_port)" "${eligible}" 'demoted target upstream'
  for port in "${eligible}" "${old}"; do
    wait_for_value "${port}" "${key}:barrier" live
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" get "${key}:counter")" 36 "final count on ${port}"
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" lrange "${key}:events" 0 -1)" "${events}" "ordered events on ${port}"
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" hget redis-gunyu-checkpoint-hash "${id}")" "${ns}" "checkpoint namespace on ${port}"
    expect_eq "$(redis_auth "${DATA_PASSWORD}" "${port}" --scan --pattern 'redis-gunyu-bisync:*')" "" "ordinary metadata on ${port}"
    final=$(ha_checkpoint "${port}" "${id}" "${live_end}")
    printf 'target\t%s\tcounter=36\tevents=served-by-a,before-request,owner-exiting,after-promotion,live\toffset=%s\n' "${port}" "${final}"
  done
  replay=$(awk '/send (aof|rdb) :/ {print; exit}' "${log}")
  printf 'first_replay\t%s\nlive_end\t%s\n' "${replay}" "${live_end}"
  [[ "${replay}" == *"send aof : runId(${id}), offset(${frozen}),"* ]] || { echo "unexpected first replay after takeover: ${replay}" >&2; return 1; }
  expect_eq "$(ha_info "${src}" stats sync_full)" "${full}" 'source full syncs during takeover'
  expect_eq "$(ha_info "${src}" stats sync_partial_ok)" "$((partial + 1))" 'source partial syncs during takeover'
  printf 'full\t%s->%s\npartial\t%s->%s\nH25-PASS\t%s\n' "${full}" "${full}" "${partial}" "$((partial + 1))" "${REPLAY_MODE}"
}
