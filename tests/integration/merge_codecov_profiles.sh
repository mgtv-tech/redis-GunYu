#!/usr/bin/env bash
set -euo pipefail

reports=${1:?expected the directory of downloaded coverage artifacts}
profiles=(
  "${reports}/unit-coverage/coverage.out"
  "${reports}/integration-7.4.1-coverage/coverage.out"
  "${reports}/integration-8.0.0-coverage/coverage.out"
)

for suite in nonbisync bisync; do
  dir="${reports}/${suite}-coverage"
  if [[ ! -s "${dir}/status.tsv" ]]; then
    echo "Missing smoke results: ${dir}/status.tsv" >&2
    exit 1
  fi
  while IFS=$'\t' read -r scenario status || [[ -n "${scenario}${status}" ]]; do
    if [[ ! "${scenario}" =~ ^${suite}-[a-z0-9-]+$ || "${status}" != PASS ]]; then
      echo "Invalid smoke result in ${dir}/status.tsv: ${scenario} ${status}" >&2
      exit 1
    fi
    profiles+=("${dir}/${scenario}/coverage.out")
  done < "${dir}/status.tsv"
done

for profile in "${profiles[@]}"; do
  if ! awk '
    NR == 1 { valid = ($0 ~ /^mode: (set|count|atomic)$/); next }
    NF != 3 || $1 !~ /\.go:[0-9]+\.[0-9]+,[0-9]+\.[0-9]+$/ || $2 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ { valid = 0; exit }
    $2 > 0 && $3 > 0 { hit = 1 }
    END { exit !(valid && hit) }
  ' "${profile}"; then
    echo "Go coverage report is missing, malformed, or has no hits: ${profile}" >&2
    exit 1
  fi
done

# Cross-package tests and E2E runs can observe different blocks of the same
# source line. Preserve every block and mark it covered if any test hit it.
echo 'mode: set'
awk '
  FNR == 1 { next }
  $1 in statements && statements[$1] != $2 {
    print "Conflicting statement counts for " $1 > "/dev/stderr"
    exit 1
  }
  {
    statements[$1] = $2
    if ($3 > 0) hits[$1] = 1
  }
  END {
    for (block in statements) print block, statements[block], hits[block] + 0
  }
' "${profiles[@]}" | LC_ALL=C sort
