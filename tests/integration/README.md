# Integration and regression runners

This directory contains the repository-level test orchestration used by local
development and GitHub Actions. All generated evidence is written below
`.artifacts/tests/` by default.

## Local entry points

| Command | Purpose | Typical duration |
| --- | --- | --- |
| `make test-static` | Formatting, vet, build, and shell syntax | minutes |
| `make test-coverage` | Unit tests and coverage threshold | minutes |
| `make test-race` | Core race-detector packages | minutes |
| `make test-race-all` | Full repository race detector | tens of minutes |
| `make test-integration` | Required Go integration tests against owned standalone and cluster Redis | minutes |
| `make test-e2e-smoke` | PR-sized non-bisync and bisync data-path smoke | minutes |
| `make test-nightly` | Core non-bisync and bisync category suites | longer-running |
| `make test-etcd ETCD_BIN=/path/to/etcd` | Optional etcd control-plane suite | minutes |
| `make test-upgrade-rollback PREVIOUS_GUNYU_BIN=/path/to/redisGunYu` | Checkpoint compatibility across previous/current/previous processes | minutes |
| `make test-sentinel-ha` | Two-GunYu Sentinel election and handover with continuous writes | minutes |
| `make test-sentinel-security` | Separate Sentinel/data ACL users and TLS permutation matrix | minutes |
| `make test-sentinel-upgrade-rollback PREVIOUS_GUNYU_BIN=/path/to/redisGunYu` | Previous direct mode to current Sentinel mode and rollback | minutes |

`redis-server` and `redis-cli` must be available in `PATH`. To select another
server binary, set `REDIS_SERVER_BIN=/absolute/path/to/redis-server` and put its
matching `redis-cli` directory first in `PATH`. If `redis-cli` is not already on
`PATH`, the helpers will use the `redis-cli` next to `REDIS_SERVER_BIN`.

Cluster test configs set `cluster-port` explicitly so the Redis Cluster bus
stays out of the typical Linux ephemeral range (32768-60999). The default
`port+10000` bus can otherwise collide with outbound sockets from `go build`
and `redis-cli` after those tools have run. `run_nightly.sh` also raises the
Linux ephemeral floor to 49152-65535 when the environment allows it, because
some leftover sockets may still sit in 32xxx-36xxx. Derived category listen
blocks stay in 20000-22767 so both the data port and the default cluster bus
remain below 32768.

## Platform support

The Bash runners support Linux and macOS on `amd64` and `arm64`. They use
portable command forms shared by BSD and GNU userlands. `ripgrep` is optional;
when it is absent, regex checks fall back to `grep -E`. Missing dependencies
are reported with platform-neutral installation guidance rather than a command
for one package manager.

Temporary files use `TMPDIR` when it is set and otherwise use `/tmp`. Redis
Modules artifacts stay inside the per-run temporary directory. The etcd
installer selects the official Linux `tar.gz` or macOS `zip` asset based on
`uname`, including native Apple Silicon packages. Native Windows shells are not
supported; use Linux, macOS, a Linux container, or WSL.

`make test-static` also forces the regex helpers through their `grep` fallback
and verifies that dependency diagnostics remain package-manager neutral. The
pull-request workflow runs this gate on both Ubuntu and macOS.

## Runners

- `run_go_integration.sh` starts one standalone and one 3-master/3-replica
  cluster, exports the discovered topology, and runs required integration
  tests with `-count=1`. The Sentinel client integration test additionally
  creates and cleans up its own 3-Sentinel/1-master/2-replica topology. Missing
  or skipped tests are rejected using `testjson_gate`. The tested packages'
  Go coverage profile is saved in `results/coverage.out`.
- Run `bash tests/integration/run_cluster_integration.sh topology` to exercise
  failover and writes during slot migration on a disposable cluster. Run
  `bash tests/integration/run_cluster_integration.sh workload` to check the
  workload and comparison CLIs against two disposable clusters. Each mode
  requires its named tests to run and records the results and cleanup status.
- `run_e2e_smoke.sh` runs representative standalone resume, cluster pipeline,
  Sentinel source/target failover, two-GunYu Sentinel handover, bidirectional
  sync, and bidirectional pipeline resume cases on dynamic ports. Set
  `SMOKE_COVERAGE=1` to build GunYu with Go coverage and collect each case in
  its own `covdata/` directory. Each case exports `coverage.out` and records
  each started GunYu PID as `collected` or `missing` in `coverage-pids.tsv`.
  CI builds the two coverage-enabled smoke jobs with Go 1.25.10 so that
  concurrent exits of the sync process can finish writing counter files.
  A force-killed process may be missing. A case with no covered statements
  fails the collection gate. Use a fresh run ID for each collection.
- On master, CI combines the unit profile, integration profiles from both Redis
  versions, and a profile for every passing smoke case. Unit and integration tests
  instrument packages across the module with `-coverpkg=./...`. The publisher
  checks each expected profile for covered statements and uploads their block-level
  union to Codecov. The Codecov project line coverage target is 90%. The Go
  statement coverage gate runs
  separately in `make test-coverage`.
- `run_sentinel_e2e.sh` also stops GunYu while Sentinel promotes a source
  replica. It reads the pre-promotion write on that replica, records both
  replication IDs, and checks partial PSYNC, the new checkpoint, and ordered
  delivery after restarting GunYu with its existing store. A second outage
  promotes the target replica after it has received the original checkpoint
  and seed data. Both target nodes must converge on the ordered writes and
  preserve a target-only key after GunYu resumes from that exact offset.
  Two further outages promote both endpoints, first source-before-target and
  then target-before-source. Writes between the promotions, exact AOF replay
  offsets and source PSYNC counters are checked for each order.
- `run_sentinel_ha_competition.sh` also restarts a paused GunYu follower,
  kills the incumbent and promotes a source replica while its successor is
  still paused. The successor must resume from the frozen checkpoint, deliver
  the writes made on both source masters, and advance the new checkpoint.
  A further case submits a target Sentinel promotion, stops the incumbent
  before waiting for either election to finish, and checks the surviving
  GunYu process against the checkpoint confirmed on the target candidate.
  Both target nodes must eventually hold all five events and the exact counter.
  Set `SENTINEL_REPLAY_MODE=sync` or `pipeline` for either Sentinel runner.
- `run_nightly.sh` dispatches the core, resilience, security, module, and
  external-cluster suites selected with `NIGHTLY_SUITE`. The etcd suite is not
  part of any default aggregate; it requires `NIGHTLY_SUITE=etcd` together with
  `ENABLE_ETCD_TESTS=1`. The `modules` suite requires `docker` with a running
  daemon plus `redis-cli` (provided in GitHub Actions from the pinned Redis
  artifact, same as the other nightly jobs).
- `run_external_cluster_regression.sh` creates two disposable clusters before
  invoking runners that flush data. Direct use of those underlying runners
  requires `ALLOW_DESTRUCTIVE_REDIS_TESTS=1` and a non-empty
  `TEST_ENVIRONMENT_ID`; non-loopback targets additionally require
  `ALLOW_NON_LOOPBACK_REDIS_TESTS=1`.
- `run_upgrade_rollback.sh` verifies that the same checkpoint/store can resume
  on previous, current, and previous binaries in sequence.
- `run_sentinel_security_matrix.sh` verifies distinct Sentinel/data ACL users,
  Sentinel-only TLS, data-only TLS, and combined TLS with real failovers.
- `run_sentinel_upgrade_rollback.sh` verifies the supported rollback boundary:
  previous releases use direct master addresses, while the current release uses
  Sentinel discovery; rollback resolves the current masters before restart.

Use `TEST_RUN_ID` to assign a reproducible run identifier and `ARTIFACT_ROOT`
to relocate evidence. Every successful or failed run keeps logs, manifests,
topology details, structured gate output, and summaries under its run directory.
The runners only terminate Redis processes whose PID files were created below
that run directory.

## Pinned dependencies

`install_redis_source.sh <version> <install-dir>` builds an exact numeric Redis
tag on Linux or macOS. `install_etcd.sh <version> <install-dir>` installs an
exact etcd release on Linux or macOS for `amd64` or `arm64`.
Installing etcd does not enable its tests. Run `make test-etcd` explicitly, or
manually dispatch the Nightly workflow with `run_etcd_tests` enabled.
Redis Modules tests default to the multi-architecture digest for
`redis/redis-stack-server:7.4.0-v8`; override `MODULE_IMAGE` only when explicitly
qualifying another image.

## Compatibility policy

| Redis line | Automated coverage | Status |
| --- | --- | --- |
| 7.4.1 | PR integration/E2E, full Nightly core, release qualification | Qualified baseline |
| 8.0.0 | PR integration and Nightly compatibility smoke | Compatibility gate |
| 8.6.2 | Locally verified standalone/cluster integration and E2E smoke | Core smoke verified; durability not qualified |

Redis 8 must not be described as durability-qualified until its 2h/4h/6h
sequence and release benchmark have passed with retained reports.
