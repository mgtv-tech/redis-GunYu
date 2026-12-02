#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$root/tests/nonbisync/lib/test_env.sh"
cd "$root"

mode=${1:-}
case "$mode" in
  topology|workload) ;;
  *) echo "usage: $0 topology|workload" >&2; exit 2 ;;
esac
server=$(resolve_redis_server_bin REDIS_SERVER_BIN REDIS_DEPLOY_ROOT)
bin_dir=$(cd "$(dirname "$server")" && pwd)
server="$bin_dir/$(basename "$server")"
[[ -x "$bin_dir/redis-cli" ]] || { echo "missing matching redis-cli in $bin_dir" >&2; exit 1; }
export PATH="$bin_dir:$PATH"
require_test_commands go redis-cli
parent=${ARTIFACT_ROOT:-$root/.artifacts/tests}
mkdir -p "$parent"
run=$(mktemp -d "$(cd "$parent" && pwd)/$mode.XXXXXX")
echo "artifact_root=$run"
results="$run/results"
mkdir "$results" "$run/redis"
export REQUIRE_REDIS_INTEGRATION=1 NEXT_COVERAGE_RESULTS="$results"
export NEXT_COVERAGE_REDIS_DIR="$run/redis"
export TEST_REDIS_CLUSTER_VERSION
TEST_REDIS_CLUSTER_VERSION=$("$server" --version | sed -n 's/.* v=\([^ ]*\).*/\1/p')
[[ -n "$TEST_REDIS_CLUSTER_VERSION" && "$(redis-cli --version)" == "redis-cli $TEST_REDIS_CLUSTER_VERSION" ]]
test_ports_derive "next-coverage-$mode"
base=$(test_port_at 0)
bases=("$base")
if [[ "$mode" == workload ]]; then bases+=("$(test_port_at 6)"); fi
test_ports_require_free "next-coverage-$mode" "${bases[@]}"
cleanup() {
  local rc=$? file pid failed=0
  set +e
  for file in "$run"/redis/*/redis.pid; do
    [[ -f "$file" ]] || continue
    read -r pid < "$file"
    [[ "$pid" =~ ^[0-9]+$ ]] || { failed=1; continue; }
    echo "stopping $pid ($file)"
    kill "$pid" 2>/dev/null
    for _ in {1..60}; do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    if kill -0 "$pid" 2>/dev/null; then failed=1; fi
  done > "$results/cleanup.log"
  test_ports_require_free "next-coverage-$mode" "${bases[@]}" >> "$results/cleanup.log" 2>&1 || failed=1
  echo "cleanup_status=$failed" >> "$results/cleanup.log"
  if ((failed)); then rc=1; fi
  echo "$rc" > "$results/exit-status.txt"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
{
  "$server" --version
  redis-cli --version
  echo "environment=${TEST_ENVIRONMENT_ID:-runner-owned-loopback}"
  echo "mode=$mode bases=${bases[*]} revision=$(git rev-parse HEAD)"
  printf 'REDIS_SERVER_BIN=%q ARTIFACT_ROOT=%q bash %q %q\n' "$server" "$parent" "$0" "$mode"
} > "$run/manifest.txt"
export NEXT_COVERAGE_CLUSTER_ADDR="127.0.0.1:$base"
module=$(go list -m)
if [[ "$mode" == topology ]]; then
  ports=()
  for i in {0..5}; do ports+=("$(test_port_at "$i")"); done
  start_cluster_with_replicas "$server" "$run/redis" topology "${ports[@]}"
  name=TestTypologyProbeRecoversBeforeRestart
  packages=(./cmd)
  pattern="^(${name}|TestWritesDuringRealSlotTransfer)$"
  required=(-require-test "$module/cmd:$name" -require-test "$module/cmd:$name/probe_error_then_master_change" -require-test "$module/cmd:TestWritesDuringRealSlotTransfer")
else
  export NEXT_COVERAGE_CLUSTER_RIGHT_ADDR="127.0.0.1:${bases[1]}"
  for first in "${bases[@]}"; do
    start_cluster "$server" "$run/redis" workload "$first" "$((first+1))" "$((first+2))"
  done
  packages=(./tests/nonbisync/cmd/nonbisync_workload ./tests/bisync/cmd/bisync_workload ./tests/bisync/cmd/bisync_compare)
  pattern='^Test(NonbisyncRichSmall|BisyncStructuresSmall|CompareListDifference|NonbisyncRejectedWriteReport|BisyncRejectedWriteReport)RealRedis$'
  required=(-require-test "$module/${packages[0]#./}:TestNonbisyncRichSmallRealRedis"
            -require-test "$module/${packages[1]#./}:TestBisyncStructuresSmallRealRedis"
            -require-test "$module/${packages[2]#./}:TestCompareListDifferenceRealRedis"
            -require-test "$module/${packages[0]#./}:TestNonbisyncRejectedWriteReportRealRedis"
            -require-test "$module/${packages[1]#./}:TestBisyncRejectedWriteReportRealRedis")
fi
for first in "${bases[@]}"; do redis-cli -p "$first" cluster nodes > "$run/nodes-$first-before.txt"; done
for pkg in "${packages[@]}"; do required+=(-require-package "$module/${pkg#./}"); done
status=0
go test -json -count=1 -timeout=120s -tags="integration,coverage_$mode" -run "$pattern" \
  -coverprofile="$results/target.out" "${packages[@]}" > "$results/test.jsonl" 2> "$results/stderr.log" || status=$?
echo "$status" > "$results/go-exit-status.txt"
for first in "${bases[@]}"; do redis-cli -p "$first" cluster nodes > "$run/nodes-$first-after.txt"; done
go run ./tests/cmd/testjson_gate -input "$results/test.jsonl" "${required[@]}" \
  -json-output "$results/gate.json" -markdown-output "$results/gate.md"
exit "$status"
