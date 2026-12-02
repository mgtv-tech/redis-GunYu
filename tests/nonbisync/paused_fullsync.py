"""H14: request a scoped fullsync on an operator-paused HA leader."""

import json
import subprocess
import sys
import time
from urllib.parse import urlencode

from scoped_fullsync import counts
from scoped_handover import api, redis, roles, shard_keys


def exercise(record, peers, target, prefix, seed):
    keys = shard_keys(seed, prefix + ":paused-fullsync")
    addresses = {p: f"127.0.0.1:{p}" for p in keys}
    initial = {q: roles(q) for q in peers}
    for addr in addresses.values():
        if sorted(initial[q].get(addr, ("missing", "")) for q in peers) != [
            ("follower", "run"), ("leader", "run")
        ]:
            raise AssertionError(f"no running leader/follower pair for {addr}: {initial}")
    selected = min(keys)
    addr = addresses[selected]
    owner = next(q for q in peers if initial[q][addr][0] == "leader")
    paused = {q: initial[q].copy() for q in peers}
    paused[owner][addr] = ("leader", "pause")
    marker = prefix + ":paused-fullsync:target-only"
    desired = {p: [] for p in keys}
    held = ["target-only-entry", "seed"]
    info = subprocess.check_output(
        ["redis-cli", "-e", "--raw", "-p", str(selected), "INFO", "replication"], text=True, timeout=5
    )
    run_id = dict(line.split(":", 1) for line in info.splitlines() if ":" in line)["master_replid"]

    def checkpoint():
        ns = redis(target, "HGET", "redis-gunyu-checkpoint-hash", run_id)
        offset = redis(target, "HGET", ns, run_id + "_offset") if ns else None
        return (ns, int(offset) if offset is not None else None)

    def append(token):
        for p, key in keys.items():
            desired[p].append(token)
            if redis(p, "RPUSH", key, token) != len(desired[p]):
                raise AssertionError(f"unexpected source list length on {key} after {token}")

    def observe():
        return dict(roles={q: roles(q) for q in peers}, psync={p: counts(p) for p in keys},
                    lists={p: redis(target, "LRANGE", key, "0", "-1") for p, key in keys.items()},
                    marker=redis(target, "GET", marker), checkpoint=checkpoint())

    def wait_for(stage, ready):
        deadline = time.monotonic() + 30
        while True:
            state = observe()
            if ready(state):
                record(stage, **state)
                return state
            if time.monotonic() >= deadline:
                raise AssertionError(f"{stage}: deadline exceeded, wanted {desired}, observed {state}")
            time.sleep(0.25)

    record("fixture", selected=addr, owner=owner, keys=keys, run_id=run_id, roles=initial)
    append("seed")
    redis(target, "SET", marker, "retain")
    before = wait_for("seed-delivered", lambda s: s["lists"] == desired and
                      s["checkpoint"][1] is not None and s["checkpoint"][1] >= 0)
    resumed = False
    try:
        api(owner, "pause", addr)
        record("paused", roles={q: roles(q) for q in peers})
        redis(target, "LPUSH", keys[selected], held[0])
        append("queued-before-request")

        def assert_held(state):
            if (state["roles"] != paused or state["psync"] != before["psync"]
                    or state["lists"][selected] != held or state["marker"] != "retain"):
                raise AssertionError(f"input pause, ownership, source sessions or target data changed: {state}")

        def held_and_delivered(state):
            assert_held(state)
            return all(state["lists"][p] == desired[p] for p in keys if p != selected)

        wait_for("queued-while-paused", held_and_delivered)
        url = f"http://127.0.0.1:{owner}/syncer/fullsync?" + urlencode({"inputs": addr})
        record("request", url=url, timeout_seconds=36)
        cmd = ["curl", "-sS", "--max-time", "36", "-XPOST", "-w", "\n%{http_code}", url]
        started = time.monotonic()
        with subprocess.Popen(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as request:
            try:
                append("request-issued")
                while request.poll() is None:
                    assert_held(observe())
                    time.sleep(0.25)
                out, err = request.communicate()
            finally:
                if request.poll() is None:
                    request.terminate()
        body, _, status = out.rpartition("\n")
        record("http", code=status, exit_code=request.returncode, body=body, stderr=err.strip(),
               elapsed=time.monotonic() - started)
        if request.returncode or status != "200":
            raise AssertionError(f"paused leader fullsync at {addr}: curl={request.returncode}, HTTP={status} {err}")
        append("queued-after-response")
        lease_end = time.monotonic() + 6  # category10's election lease

        def paused_after_response(state):
            if state["checkpoint"][1] is not None:
                raise AssertionError(f"fullsync accepted with selected checkpoint still present: {state}")
            return held_and_delivered(state) and time.monotonic() >= lease_end

        wait_for("accepted-still-paused", paused_after_response)
        # A successful request has cleared the selected history. Explicit resume
        # must fetch a new RDB: incremental replay would leave the target entry.
        api(owner, "resume", addr)
        resumed = True

        def recovered(state):
            for p in keys:
                if p != selected and (state["psync"][p] != before["psync"][p] or any(
                        state["roles"][q].get(addresses[p]) != initial[q][addresses[p]] for q in peers)):
                    raise AssertionError(f"unselected input {p} changed: {state}")
            return (state["roles"] == initial and state["lists"] == desired and state["marker"] == "retain"
                    and state["psync"][selected][0] == before["psync"][selected][0] + 1
                    and state["checkpoint"][1] is not None and state["checkpoint"][1] > before["checkpoint"][1])

        snapshot = wait_for("snapshot-repaired", recovered)
        append("live-after-snapshot")
        wait_for("live-delivered", lambda s: recovered(s) and s["checkpoint"][1] > snapshot["checkpoint"][1])
        source = {p: redis(p, "LRANGE", key, "0", "-1") for p, key in keys.items()}
        if source != desired:
            raise AssertionError(f"source ledger differs: {source} != {desired}")
        record("H14-PASS", source=source)
    except Exception as error:
        record("H14-FAIL", error=str(error), expected=desired)
        try:
            record("failure-state", **observe())
        except Exception as diagnostic_error:
            record("failure-state-unavailable", error=str(diagnostic_error))
        if not resumed:
            try:
                api(owner, "resume", addr)
                record("cleanup-resume", owner=owner, input=addr)
            except Exception as cleanup_error:
                record("cleanup-resume-error", error=str(cleanup_error))
        raise


if __name__ == "__main__":
    evidence, a, b, target, prefix, seed = sys.argv[1:]
    with open(evidence, "w", encoding="utf-8") as log:
        def record(stage, **values):
            print(json.dumps(dict(stage=stage, **values)), file=log, flush=True)

        exercise(record, [a, b], target, prefix, seed)
