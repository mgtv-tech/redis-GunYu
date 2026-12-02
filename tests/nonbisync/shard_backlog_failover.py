"""H24: restart after one promoted Cluster shard loses its PSYNC backlog."""

import json
import re
import subprocess
import sys
import time
from pathlib import Path

from scoped_handover import shard_keys


def cli(port, *args, follow=False, raw=False):
    options = ["-c"] if follow else []
    reply = subprocess.check_output(["redis-cli", "-e", *options, "--raw" if raw else "--json",
                                     "-p", str(port), *args], text=True, timeout=5)
    return reply.strip() if raw else json.loads(reply)


def info(port, section="replication"):
    return dict(line.split(":", 1) for line in cli(port, "INFO", section, raw=True).splitlines() if ":" in line)


def stats(port):
    fields = info(port, "stats")
    return {k: int(fields[k]) for k in ("sync_full", "sync_partial_ok", "sync_partial_err")}


def require(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"{label}: expected {expected}, observed {actual}")


def wait(label, read, ready):
    deadline = time.monotonic() + 25
    while True:
        value = read()
        if ready(value):
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"{label}: deadline exceeded; last observed {value}")
        time.sleep(0.1)


def checkpoint(target, run_id):
    name = cli(target, "HGET", "redis-gunyu-checkpoint-hash", run_id, follow=True)
    if not name:
        return None
    history, offset = cli(target, "HMGET", name, run_id + "_runid", run_id + "_offset", follow=True)
    if history == run_id and offset is not None:
        return {"name": name, "id": history, "offset": int(offset)}
    return None


STEPS = [("seed", 5), ("before-promotion", 7), ("after-promotion", 11),
         ("live", 13), ("short-outage", 17), ("restarted", 19)]


def write_step(shard, index):
    key, port = shard["key"], shard["port"]
    token, delta = STEPS[index]
    require(cli(port, "RPUSH", key, token), index + 1, key + " source list")
    require(cli(port, "INCRBY", key + ":count", str(delta)),
            sum(d for _, d in STEPS[:index + 1]), key + " source counter")


def check_business(shards, target, index):
    for s in shards:
        key = s["key"]
        want = ([v for v, _ in STEPS[:index + 1]], str(sum(d for _, d in STEPS[:index + 1])))
        wait(key, lambda: (cli(target, "LRANGE", key, "0", "-1", follow=True),
                           cli(target, "GET", key + ":count", follow=True)), lambda v: v == want)


def run(evidence, source, target, prefix, phase, log=None):
    def record(stage, **fields):
        with open(evidence, "a", encoding="utf-8") as stream:
            print(json.dumps(dict(stage=stage, **fields)), file=stream)

    if phase == "seed":
        keys = shard_keys(source, prefix)
        shards = []
        for port in sorted(keys):
            # Eliminate unrelated periodic PING bytes at the measured checkpoint.
            cli(port, "CONFIG", "SET", "repl-ping-replica-period", "3600")
            shard = {"port": port, "key": keys[port], "id": info(port)["master_replid"]}
            write_step(shard, 0)
            shards.append(shard)
        check_business(shards, target, 0)
        for s in shards:
            minimum = int(info(s["port"])["master_repl_offset"])
            wait("seed checkpoint", lambda: checkpoint(target, s["id"]), lambda c: c and c["offset"] >= minimum)
        selected = shards[0]["port"]
        replicas = [node[1] for _, _, master, *copies in cli(source, "CLUSTER", "SLOTS")
                    if master[1] == selected for node in copies]
        require(len(replicas), 1, "selected shard replica count")
        record("seed", shards=shards, selected=selected, candidate=replicas[0])
        return

    history = {row["stage"]: row for row in map(json.loads, Path(evidence).read_text().splitlines())}
    seed = history["seed"]
    if phase == "promote":
        shards = seed["shards"]
        old, new = seed["selected"], seed["candidate"]
        for s in shards:
            s["frozen"] = checkpoint(target, s["id"])
            write_step(s, 1)
        old_id = shards[0]["id"]
        boundary = int(info(old)["master_repl_offset"])
        replica = wait("replica received old master's writes", lambda: info(new),
             lambda r: r.get("master_port") == str(old) and r.get("master_link_status") == "up"
             and int(r["slave_repl_offset"]) >= boundary)
        require(cli(new, "CLUSTER", "FAILOVER"), "OK", "coordinated failover")
        wait("candidate promoted", lambda: info(new), lambda r: r["role"] == "master")
        wait("old master joined promoted replica", lambda: info(old),
             lambda r: r.get("master_port") == str(new) and r.get("master_link_status") == "up")
        promoted = info(new)
        require(promoted["master_replid2"], old_id, "previous RunID on promoted master")
        if promoted["master_replid"] == old_id or int(promoted["second_repl_offset"]) < boundary:
            raise AssertionError(f"unexpected promotion history at {boundary}: {promoted}")
        selected = shards[0]
        selected.update(port=new, id=promoted["master_replid"])
        require(cli(new, "LRANGE", selected["key"], "0", "-1"), [t for t, _ in STEPS[:2]], "promoted list")
        require(cli(new, "GET", selected["key"] + ":count"), "12", "promoted counter")
        for s in shards:
            write_step(s, 2)
        last_business = int(info(new)["master_repl_offset"])
        cli(new, "CONFIG", "SET", "repl-ping-replica-period", "3600")
        cli(new, "CONFIG", "SET", "repl-backlog-size", "16384")
        # Rewrite a single key so the RDB stays small while replication history expires.
        for _ in range(128):
            if int(info(new)["repl_backlog_first_byte_offset"]) > last_business:
                break
            cli(new, "SET", selected["key"] + ":pad", "x" * 16384)
        require(cli(new, "DEL", selected["key"] + ":pad"), 1, "remove backlog padding")
        check_business(shards, target, 0)
        # All six discovery endpoints must agree before measuring a single cold
        # start. A stale two-master view can legitimately trigger a second PSYNC.
        expected_masters = sorted(s["port"] for s in shards)
        def cluster_views():
            return {p: sorted(n["port"] for shard in cli(p, "CLUSTER", "SHARDS") if shard["slots"]
                              for n in shard["nodes"] if n["role"] == "master" and n["health"] == "online")
                    for p in range(int(source), int(source) + 6)}
        views = wait("published online masters on every discovery endpoint", cluster_views,
                     lambda result: all(v == expected_masters for v in result.values()))
        for s in shards:
            data = info(s["port"])
            s["first"], s["end"] = int(data["repl_backlog_first_byte_offset"]), int(data["master_repl_offset"])
            if s["port"] == new:
                if not s["frozen"]["offset"] < last_business < s["first"]:
                    raise AssertionError(f"selected shard did not lose offline business history: {s}")
            elif not 0 < s["first"] <= s["frozen"]["offset"] + 1 <= s["end"]:
                raise AssertionError(f"control lost its retained backlog: {s}")
            require(checkpoint(target, s["frozen"]["id"]), s["frozen"], "frozen output")
            s["stats"] = stats(s["port"])
        record("promoted-offline", old=old, new=new, old_id=old_id, before_promotion_offset=boundary,
               replica_offset=int(replica["slave_repl_offset"]), second_repl_offset=int(promoted["second_repl_offset"]),
               last_business=last_business, published_masters=views, shards=shards)
        return

    shards = history["promoted-offline"]["shards"]
    if phase == "short-outage":
        for s in shards:
            s["frozen"] = checkpoint(target, s["id"])
            s["stats"] = stats(s["port"])
            write_step(s, 4)
            data = info(s["port"])
            if not 0 < int(data["repl_backlog_first_byte_offset"]) <= s["frozen"]["offset"] + 1 <= int(data["master_repl_offset"]):
                raise AssertionError(f"short outage lost backlog on {s['port']}")
            require(checkpoint(target, s["id"]), s["frozen"], "checkpoint during second outage")
        check_business(shards, target, 3)
        record("short-offline", shards=shards)
        return

    mixed = phase == "mixed"
    if not mixed:
        require(phase, "recovered", "phase")
        shards = history["short-offline"]["shards"]
    check_business(shards, target, 2 if mixed else 4)
    live_boundaries = {}
    for s in shards:
        write_step(s, 3 if mixed else 5)
        live_boundaries[s["port"]] = int(info(s["port"])["master_repl_offset"])
    check_business(shards, target, 3 if mixed else 5)
    for s in shards:
        port, run_id = s["port"], s["id"]
        gap = mixed and port == seed["candidate"]
        end = wait("advanced checkpoint", lambda: checkpoint(target, run_id),
                   lambda c: c and c["offset"] >= live_boundaries[port] > s["frozen"]["offset"])
        after = stats(port)
        replay = next((line for line in Path(log).read_text().splitlines()
                       if f"[RedisOutput(127.0.0.1:{port})] send " in line and re.search(r"send (rdb|aof) :", line)), "")
        record(phase + "-shard", port=port, confirmed=end, before=s["frozen"], first_replay=replay,
               live_boundary=live_boundaries[port], psync_before=s["stats"], psync_after=after)
        match = re.search(r"send (rdb|aof) : runId\(([^)]*)\), offset\((\d+)\)", replay)
        if not match:
            raise AssertionError(f"missing first replay on {port}: {replay}")
        require((match[1], match[2]), ("rdb" if gap else "aof", run_id), f"first replay on {port}")
        require(after["sync_full"] - s["stats"]["sync_full"], int(gap), f"full sync count on {port}")
        if gap:
            if not s["end"] <= int(match[3]) <= end["offset"]:
                raise AssertionError(f"RDB boundary outside retained history: {replay}, {end}")
        else:
            require(int(match[3]), s["frozen"]["offset"], f"AOF boundary on {port}")
            require(end["name"], s["frozen"]["name"], f"checkpoint namespace on {port}")
            require(after["sync_partial_ok"] - s["stats"]["sync_partial_ok"], 1, f"partial sync count on {port}")
    record("mixed-PASS" if mixed else "H24-PASS", counter=36 if mixed else 72,
           events=[t for t, _ in STEPS[:4 if mixed else 6]])


if __name__ == "__main__":
    try:
        run(*sys.argv[1:])
    except Exception as error:
        with open(sys.argv[1], "a", encoding="utf-8") as stream:
            print(json.dumps(dict(stage="H24-FAIL", phase=sys.argv[5], error=str(error))), file=stream)
        raise
