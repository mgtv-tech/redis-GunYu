"""Scoped fullsync before the first resume of a cold-started HA leader or follower."""

import json
import subprocess
import sys
import time
from urllib.parse import urlencode

from scoped_fullsync import counts
from scoped_handover import api, redis, roles, shard_keys


def exercise(phase, evidence, a, b, target, prefix, seed):
    keys = shard_keys(seed, prefix + ":cold-paused-fullsync")
    selected = min(keys)
    addr = f"127.0.0.1:{selected}"
    marker = prefix + ":cold-paused-fullsync:target-only"
    info = subprocess.check_output(
        ["redis-cli", "-e", "--raw", "-p", str(selected), "INFO", "replication"], timeout=5, text=True
    )
    run_id = dict(line.split(":", 1) for line in info.splitlines() if ":" in line)["master_replid"]

    def state():
        ns = redis(target, "HGET", "redis-gunyu-checkpoint-hash", run_id)
        offset = redis(target, "HGET", ns, run_id + "_offset") if ns else None
        return dict(roles={q: roles(q) for q in (a, b)}, psync={p: counts(p) for p in keys},
                    lists={p: redis(target, "LRANGE", k, "0", "-1") for p, k in keys.items()},
                    marker=redis(target, "GET", marker), offset=int(offset) if offset is not None else None)

    def append(token, length):
        for p, key in keys.items():
            if redis(p, "RPUSH", key, token) != length:
                raise AssertionError(f"unexpected source ledger length: {key}, {token}, expected {length}")

    def record(stage, **fields):
        if phase == "follower":
            stage = "H18-" + stage
        with open(evidence, "a", encoding="utf-8") as log:
            print(json.dumps(dict(stage=stage, **fields)), file=log)

    def wait(stage, ready):
        end = time.monotonic() + 30
        while True:
            current = state()
            if ready(current):
                record(stage, **current)
                return current
            if time.monotonic() >= end:
                raise AssertionError(f"{stage}: deadline exceeded, observed {current}")
            time.sleep(0.25)

    if phase == "seed":
        with open(evidence, "w", encoding="utf-8") as log:
            print(json.dumps(dict(stage="fixture", selected=addr, run_id=run_id, keys=keys)), file=log)
        append("seed", 1)
        wait("seed-delivered", lambda s: all(items == ["seed"] for items in s["lists"].values())
             and s["offset"] is not None and s["offset"] >= 0)
        redis(target, "LPUSH", keys[selected], "target-only-entry")
        redis(target, "SET", marker, "retain")
        initial = state()
        record("before-restart", **initial)
        for p in keys:
            pair = sorted(initial["roles"][q].get(f"127.0.0.1:{p}", ("missing", "")) for q in (a, b))
            if pair != [("follower", "run"), ("leader", "run")]:
                raise AssertionError(f"unexpected ownership before stopping the two GunYu processes: {initial}")
        return

    with open(evidence, encoding="utf-8") as log:
        history = {entry["stage"]: entry for entry in map(json.loads, log)}
    fixture, before = history["fixture"], history["before-restart"]
    if (phase not in ("check", "follower") or fixture["selected"] != addr or fixture["run_id"] != run_id
            or fixture["keys"] != {str(p): k for p, k in keys.items()}):
        raise AssertionError(f"invalid cold-restart fixture: {phase}, {fixture}")

    def delivered(s, events, selected_values):
        return all(items == (selected_values if p == selected else events) for p, items in s["lists"].items())

    if phase == "check":
        caller = a
        paused = {q: {f"127.0.0.1:{p}": (role, "pause") for p in keys}
                  for q, role in ((a, "leader"), (b, "follower"))}
        held = ["target-only-entry", "seed"]
        current = state()
        record("cold-roles", **current)
        if (current["roles"] != paused or current["marker"] != "retain" or current["lists"][selected] != held
                or current["offset"] is None or current["offset"] < before["offset"]):
            raise AssertionError(f"unexpected initial paused state: {current}")

        other_inputs = ",".join(f"127.0.0.1:{p}" for p in keys if p != selected)
        for q in (a, b):
            api(q, "resume", other_inputs)
            for p in keys:
                if p != selected:
                    paused[q][f"127.0.0.1:{p}"] = (paused[q][addr][0], "run")
        events = ["seed", "cold-queued"]
        append(events[-1], len(events))
        base = wait("unselected-running", lambda s: s["roles"] == paused and s["marker"] == "retain"
                    and delivered(s, events, held))
        if base["psync"][selected] != current["psync"][selected]:
            raise AssertionError(f"initially paused source reconnected: {current} -> {base}")
        events.append("request-issued")
        append(events[-1], len(events))
    else:
        # H17 resumed A but never resumed the selected follower on B.
        caller = b
        if "H17-PASS" not in history:
            raise AssertionError("missing completed cold-leader fullsync")
        paused = {q: {f"127.0.0.1:{p}": (role, "run") for p in keys}
                  for q, role in ((a, "leader"), (b, "follower"))}
        paused[b][addr] = ("follower", "pause")
        events = [*history["live-delivered"]["lists"][str(selected)], "before-handover"]
        append(events[-1], len(events))
        base = wait("old-leader-delivered", lambda s: s["roles"] == paused and s["marker"] == "retain"
                    and delivered(s, events, events) and s["offset"] is not None
                    and s["offset"] > history["live-delivered"]["offset"])
        held = ["follower-target-only-entry", *events]
        if redis(target, "LPUSH", keys[selected], held[0]) != len(held):
            raise AssertionError(f"could not diverge the selected target list {keys[selected]}")
        paused[a][addr] = ("follower", "run")
        paused[b][addr] = ("leader", "pause")

    url = f"http://127.0.0.1:{caller}/syncer/fullsync?" + urlencode({"inputs": addr})
    started = time.monotonic()
    record("request", url=url, timeout_seconds=36)
    reply = subprocess.run(["curl", "-sS", "--max-time", "36", "-XPOST", "-w", "\n%{http_code}", url],
                           capture_output=True, text=True, timeout=40)
    body, _, code = reply.stdout.rpartition("\n")
    record("http", code=code, exit_code=reply.returncode, body=body, stderr=reply.stderr.strip(),
           elapsed=time.monotonic() - started)
    if reply.returncode or code != "200":
        record("request-failed", **state())
        raise AssertionError(f"fullsync on {caller} for {addr}: HTTP={code}, curl={reply.returncode}")
    if phase == "follower":
        # Send after the response so the retiring leader cannot replay this event.
        events.append("while-new-leader-paused")
        append(events[-1], len(events))
    after = wait("still-paused", lambda s: delivered(s, events, held) and s["roles"] == paused
                 and s["psync"] == base["psync"] and s["marker"] == "retain")
    if after["offset"] is not None:
        raise AssertionError(f"successful fullsync retained selected checkpoint while paused: {after}")
    api(caller, "resume", addr)
    paused[caller][addr] = ("leader", "run")

    def repaired(s):
        return (s["roles"] == paused and s["marker"] == "retain" and delivered(s, events, events)
                and s["psync"][selected][0] == base["psync"][selected][0] + 1
                and all(s["psync"][p] == base["psync"][p] for p in keys if p != selected)
                and s["offset"] is not None and s["offset"] > base["offset"])

    snapshot = wait("snapshot-repaired", repaired)
    events.append("handover-live" if phase == "follower" else "live")
    append(events[-1], len(events))
    wait("live-delivered", lambda s: repaired(s) and s["offset"] > snapshot["offset"])
    record("PASS" if phase == "follower" else "H17-PASS")


if __name__ == "__main__":
    try:
        exercise(*sys.argv[1:])
    except Exception as error:
        with open(sys.argv[2], "a", encoding="utf-8") as log:
            case = "H18" if sys.argv[1] == "follower" else "H17"
            print(json.dumps(dict(stage=case + "-FAIL", phase=sys.argv[1], error=str(error))), file=log)
        raise
