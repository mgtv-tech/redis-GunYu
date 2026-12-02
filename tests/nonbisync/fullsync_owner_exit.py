"""H21: lose the owner after its fullsync reset, before the selected input resumes."""

import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from scoped_fullsync import counts
from scoped_handover import api, redis, roles, shard_keys


def replay_result(selected, source, target, source_count, target_count, target_only):
    ledger = ["seed", "owner-exited", "live"]
    expected = dict.fromkeys(source, ledger)
    if source == expected and source_count == "23" and target_only == "keep":
        if target == expected and target_count == "23":
            return "H21-PASS"
        duplicate = {**expected, selected: ["target-only-entry", "seed", *ledger]}
        if target == duplicate and target_count == "28":
            return "H21-KNOWN-FAIL"
    raise AssertionError(f"new owner reached the replay barrier: source={source}, target={target}, "
                         f"source count={source_count}, target count={target_count}, target-only={target_only}")


def run(phase, evidence, a, b, target, prefix, seed, peer_store):
    keys = shard_keys(seed, prefix + ":fullsync-owner-exit")
    private = prefix + ":fullsync-owner-exit:target-only"

    def record(stage, **fields):
        with open(evidence, "a", encoding="utf-8") as stream:
            print(json.dumps(dict(stage=stage, **fields)), file=stream)

    def lists(port):
        return {p: redis(port or p, "LRANGE", key, "0", "-1") for p, key in keys.items()}

    def append(token, length):
        for p, key in keys.items():
            if redis(p, "RPUSH", key, token) != length:
                raise AssertionError(f"unexpected source ledger length on {p} after {token}")

    def wait(label, probe, expected):
        end = time.monotonic() + 30
        while True:
            actual = probe()
            if actual == expected:
                return
            if time.monotonic() >= end:
                raise AssertionError(f"{label}: expected {expected}, observed {actual}")
            time.sleep(0.25)

    def checkpoint(run_id):
        ns = redis(target, "HGET", "redis-gunyu-checkpoint-hash", run_id)
        if ns:
            offset = redis(target, "HGET", ns, run_id + "_offset")
            if offset is not None:
                if redis(target, "HGET", ns, run_id + "_runid") != run_id:
                    raise AssertionError(f"checkpoint in {ns} has wrong RunID")
                return int(offset)
        return None

    if phase == "prepare":
        # Use a shard for which B already has a snapshot older than our new list.
        for peer in (a, b):
            api(peer, "resume", "all")
        left, right = roles(a), roles(b)
        for selected in sorted(keys):
            addr = f"127.0.0.1:{selected}"
            if left.get(addr) != ("leader", "run") or right.get(addr) != ("follower", "run"):
                continue
            info = subprocess.check_output(["redis-cli", "-e", "--raw", "-p", str(selected),
                                            "INFO", "replication"], timeout=5, text=True)
            run_id = dict(line.split(":", 1) for line in info.splitlines() if ":" in line)["master_replid"]
            snapshots = sorted(p.name for p in (Path(peer_store) / run_id).glob("*.rdb") if p.stat().st_size)
            if snapshots:
                break
        else:
            raise AssertionError(f"expected A to own an input with a snapshot on B: A={left}, B={right}")

        record("fixture", selected=selected, run_id=run_id, peer_snapshots=snapshots, roles={a: left, b: right})
        counter = keys[selected] + ":count"
        if redis(selected, "INCRBY", counter, "5") != 5:
            raise AssertionError("unexpected initial counter")
        append("seed", 1)
        wait("replicated seeds", lambda: lists(target), {p: ["seed"] for p in keys})
        wait("replicated counter", lambda: redis(target, "GET", counter), "5")
        original = checkpoint(run_id)
        if original is None or original <= 0:
            raise AssertionError(f"missing source checkpoint before reset: {original}")
        api(b, "pause", addr)
        api(a, "pause", addr)
        if redis(target, "LPUSH", keys[selected], "target-only-entry") != 2:
            raise AssertionError("failed to seed target divergence")
        redis(target, "SET", private, "keep")
        counters = counts(selected)
        url = f"http://127.0.0.1:{a}/syncer/fullsync?" + urlencode({"inputs": addr})
        with urlopen(Request(url, method="POST"), timeout=36) as reply:
            status = reply.status
        held = ["target-only-entry", "seed"]
        state = {q: roles(q)[addr] for q in (a, b)}
        record("reset", http=status, roles=state, old_offset=original, offset=checkpoint(run_id),
               psync=counts(selected), target_list=redis(target, "LRANGE", keys[selected], "0", "-1"))
        if (status != 200 or checkpoint(run_id) is not None or counts(selected) != counters
                or state != {a: ("leader", "pause"), b: ("follower", "pause")}
                or redis(target, "LRANGE", keys[selected], "0", "-1") != held):
            raise AssertionError("expected an accepted reset, both inputs paused, and no snapshot replay")
        return

    with open(evidence, encoding="utf-8") as stream:
        history = {s["stage"]: s for s in map(json.loads, stream)}
    selected, run_id = history["fixture"]["selected"], history["fixture"]["run_id"]
    addr = f"127.0.0.1:{selected}"
    counter = keys[selected] + ":count"
    wait("B takeover", lambda: roles(b), {f"127.0.0.1:{p}": ("leader", "pause" if p == selected else "run")
                                          for p in keys})
    append("owner-exited", 2)
    if redis(selected, "INCRBY", counter, "7") != 12 or redis(target, "GET", counter) != "5":
        raise AssertionError("unexpected counter while the elected peer is paused")
    expect = {p: ["target-only-entry", "seed"] if p == selected else ["seed", "owner-exited"] for p in keys}
    wait("unselected inputs while B is paused", lambda: lists(target), expect)
    if checkpoint(run_id) is not None or list(counts(selected)) != history["reset"]["psync"]:
        raise AssertionError("selected checkpoint or source session changed before B resumed")
    record("peer-owns-paused", roles=roles(b), lists=lists(target))
    api(b, "resume", addr)
    append("live", 3)
    if redis(selected, "INCRBY", counter, "11") != 23:
        raise AssertionError("unexpected live source count")
    # This command follows all selected business writes in the same source stream.
    barrier = keys[selected] + ":barrier"
    redis(selected, "SET", barrier, "applied")
    wait("new owner replay barrier", lambda: redis(target, "GET", barrier), "applied")
    for p in keys:
        if p != selected:
            wait("live control input", lambda: redis(target, "LRANGE", keys[p], "0", "-1"),
                 ["seed", "owner-exited", "live"])
    wait("new checkpoint", lambda: (checkpoint(run_id) or 0) > history["reset"]["old_offset"], True)
    source, actual = lists(None), lists(target)
    source_count, target_count = (redis(p, "GET", counter) for p in (selected, target))
    target_only = redis(target, "GET", private)
    record("replayed", roles=roles(b), psync=counts(selected), offset=checkpoint(run_id), source=source,
           target=actual, target_only=target_only,
           source_count=source_count, target_count=target_count)
    result = replay_result(selected, source, actual, source_count, target_count, target_only)
    record(result)
    if result == "H21-KNOWN-FAIL":
        return 10  # The category runner reports this specific divergence as non-blocking.


if __name__ == "__main__":
    try:
        sys.exit(run(*sys.argv[1:]))
    except Exception as error:
        with open(sys.argv[2], "a", encoding="utf-8") as log:
            print(json.dumps(dict(stage="H21-FAIL", phase=sys.argv[1], error=str(error))), file=log)
        raise
