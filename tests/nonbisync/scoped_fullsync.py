"""Check fullsync scope on local, remote, and mixed-ownership HA inputs."""

import json
import subprocess
import sys
import time
from urllib.parse import urlencode

from scoped_handover import redis, roles, shard_keys


def counts(port):
    reply = subprocess.check_output(
        ["redis-cli", "-e", "--raw", "-p", str(port), "INFO", "stats"], text=True, timeout=5
    )
    fields = dict(line.split(":", 1) for line in reply.splitlines() if ":" in line)
    return int(fields["sync_full"]), int(fields["sync_partial_ok"])


def run_case(record, phase, peers, target, prefix, seed):
    keys = shard_keys(seed, prefix + ":fullsync:" + phase)
    inputs = {p: f"127.0.0.1:{p}" for p in keys}
    initial = {peer: roles(peer) for peer in peers}
    for addr in inputs.values():
        pair = sorted(initial[peer].get(addr, ("missing", "")) for peer in peers)
        if pair != [("follower", "run"), ("leader", "run")]:
            raise AssertionError(f"{addr} is not ready on both peers: {initial}")
    # Select a follower that will still have at least one unrelated follower
    # input after it acquires the requested shard.
    follower = min(peers, key=lambda p: sum(role == "leader" for role, _ in initial[p].values()))
    owner = next(peer for peer in peers if peer != follower)
    remote = min(p for p in keys if initial[owner][inputs[p]] == ("leader", "run"))
    caller = owner if phase == "owner" else follower
    selected = [remote]
    requested = [inputs[remote]]
    if phase == "H13-mixed":
        owned = [p for p in keys if initial[caller][inputs[p]] == ("leader", "run")]
        if len(owned) != 1:
            raise AssertionError(f"mixed case needs a 1:2 ownership split: {initial}")
        local = owned[0]
        replicas = {
            master[1]: replicas_for_master[0][1]
            for _, _, master, *replicas_for_master in redis(seed, "CLUSTER", "SLOTS")
            if replicas_for_master
        }
        if local not in replicas or remote not in replicas:
            raise AssertionError(f"missing replica addresses for selected inputs: {replicas}")
        selected.append(local)
        # The remote shard is reachable only via its replica alias in this
        # request. The local replica and master must resolve to a single input.
        requested = [f"127.0.0.1:{replicas[remote]}", f"127.0.0.1:{replicas[local]}", inputs[local]]
    unrelated = [p for p in keys if p not in selected]
    marker = prefix + ":fullsync:" + phase + ":target-only"
    expected = {p: ["seed"] for p in keys}

    def read_lists():
        return {p: redis(target, "LRANGE", key, "0", "-1") for p, key in keys.items()}

    for p, key in keys.items():
        if redis(p, "RPUSH", key, "seed") != 1:
            raise AssertionError(f"fixture key already exists: {key}")
    deadline = time.monotonic() + 30
    while read_lists() != expected:
        if time.monotonic() >= deadline:
            raise AssertionError(f"initial ledger did not converge: {read_lists()}")
        time.sleep(0.2)
    # Only the snapshot can repair this target-side change. Deliberately omit
    # flushdb from the request and check that an unrelated target key survives.
    for p in selected:
        if redis(target, "LPUSH", keys[p], "destination-only-entry") != 2:
            raise AssertionError(f"could not introduce divergence on {keys[p]}")
    redis(target, "SET", marker, "retain")
    before = {p: counts(p) for p in keys}
    selected_addresses = [inputs[p] for p in selected]
    record(phase + "-request", caller=caller, selected=selected_addresses[0] if len(selected) == 1 else selected_addresses,
           requested=requested, roles=initial, psync=before)
    url = f"http://127.0.0.1:{caller}/syncer/fullsync?" + urlencode({"inputs": ",".join(requested)})
    cmd = ["curl", "-sS", "--max-time", "36", "-o", "/dev/null", "-w", "%{http_code}", "-XPOST", url]
    started = time.monotonic()
    moved = False
    wrote_after_rdb = False
    response = None
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as request:
        try:
            while True:
                now = {peer: roles(peer) for peer in peers}
                for p in unrelated:
                    addr = inputs[p]
                    if any(now[q].get(addr) != initial[q][addr] for q in peers):
                        record(phase + "-scope-change", roles=now, input=addr)
                        raise AssertionError(f"unrelated role or state changed: {addr}")
                caller_owns_selected = all(now[caller].get(inputs[p]) == ("leader", "run") for p in selected)
                if not moved and caller_owns_selected:
                    moved = True
                    for p in unrelated:
                        expected[p].append("while-requested")
                        redis(p, "RPUSH", keys[p], "while-requested")
                    record(phase + "-caller-is-leader", roles=now, elapsed=time.monotonic() - started)
                if response is None and request.poll() is not None:
                    http, error = request.communicate()
                    response = (request.returncode, http, error.strip())
                    record(phase + "-http", result=response, elapsed=time.monotonic() - started)
                target_lists = read_lists()
                after = {p: counts(p) for p in keys}
                sentinel = redis(target, "GET", marker)
                peer = next(p for p in peers if p != caller)
                ready = caller_owns_selected and all(now[peer].get(inputs[p]) == ("follower", "run") for p in selected)
                intact = all(after[p] == before[p] for p in unrelated)
                if sentinel != "retain" or not intact or (response and response[:2] != (0, "200")):
                    break
                one_rdb_each = all(after[p][0] == before[p][0] + 1 for p in selected)
                if response and ready and target_lists == expected and one_rdb_each:
                    if wrote_after_rdb:
                        record(phase + "-PASS", roles=now, lists=target_lists, psync=after, target_only=sentinel)
                        return
                    # Require live incremental delivery after the new snapshots.
                    events = ["after-rdb", "after-rdb-2"] if phase == "H13-mixed" else ["after-rdb"]
                    for event in events:
                        for p in selected:
                            redis(p, "RPUSH", keys[p], event)
                            expected[p].append(event)
                    wrote_after_rdb = True
                if time.monotonic() - started >= 52:
                    break
                time.sleep(0.4)
            record(phase + "-FAIL", http=response, elapsed=time.monotonic() - started,
                   roles=now, lists=target_lists, expected=expected, psync=after, target_only=sentinel)
            raise AssertionError(f"{phase} fullsync failed for {requested}: http={response}, psync={before} -> {after}")
        finally:
            if request.poll() is None:
                request.terminate()


if __name__ == "__main__":
    evidence, a, b, target, prefix, seed = sys.argv[1:]
    with open(evidence, "w", encoding="utf-8") as log:
        def record(stage, **values):
            print(json.dumps(dict(stage=stage, **values)), file=log, flush=True)

        failures = []
        for phase in ("owner", "follower", "H13-mixed"):
            try:
                run_case(record, phase, [a, b], target, prefix, seed)
            except AssertionError as error:
                record(phase + "-error", message=str(error))
                failures.append(str(error))
        if failures:
            raise SystemExit("\n".join(failures))
