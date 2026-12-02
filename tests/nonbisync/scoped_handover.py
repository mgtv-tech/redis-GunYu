"""Exercise a planned handover using the two running GunYu processes in category10."""

import binascii
import json
import subprocess
import sys
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def redis(port, *args):
    reply = subprocess.check_output(
        ["redis-cli", "-e", "--json", "-p", str(port), *args], text=True, timeout=5
    )
    return json.loads(reply)


def api(port, action, input_addr=None):
    url = f"http://127.0.0.1:{port}/syncer/{action}"
    if input_addr is not None:
        url += "?" + urlencode({"inputs": input_addr})
    req = Request(url, method="GET" if input_addr is None else "POST")
    with urlopen(req, timeout=3) as response:
        return response.read()


def roles(port):
    rows = json.loads(api(port, "status"))
    result = {r["Input"]: (r["Role"], r["State"]) for r in rows}
    if len(result) != len(rows):
        raise AssertionError(f"duplicate input on GunYu {port}: {rows}")
    return result


def shard_keys(seed, prefix):
    result = {}
    for first, last, owner, *_ in redis(seed, "CLUSTER", "SLOTS"):
        port = owner[1]
        if port in result:
            continue
        # The hash tag places the business write on this exact input. Issue it
        # directly to its master so an incorrect slot choice fails the test.
        for index in range(65536):
            tag = f"handover-{index}"
            if first <= binascii.crc_hqx(tag.encode(), 0) % 16384 <= last:
                result[port] = f"{prefix}:handover:{{{tag}}}"
                break
    if len(result) != 3:
        raise AssertionError(f"expected three source masters, got {result}")
    return result


def exercise(log, port_a, port_b, target, prefix, seed, log_a):
    keys = shard_keys(seed, prefix)
    selected = min(keys)
    address = f"127.0.0.1:{selected}"
    expected = {p: [] for p in keys}

    def record(stage, **values):
        print(json.dumps(dict(stage=stage, **values)), file=log, flush=True)

    def wait_input_roles(stage, b_leaders, changing, paused_b=(), stable_for=0):
        want_a, want_b = {}, {}
        for p in keys:
            addr = f"127.0.0.1:{p}"
            want_a[addr] = ("follower" if p in b_leaders else "leader", "run")
            want_b[addr] = ("leader" if p in b_leaders else "follower", "pause" if p in paused_b else "run")
        unchanged = {f"127.0.0.1:{p}" for p in keys if p not in changing}
        deadline = time.monotonic() + 45
        stable_since = None
        while True:
            a, b = roles(port_a), roles(port_b)
            for addr in unchanged:
                if a.get(addr) != want_a[addr] or b.get(addr) != want_b[addr]:
                    record(stage + "-unexpected-roles", input=addr, a=a, b=b)
                    raise AssertionError(f"{stage}: unrelated input {addr} changed: A={a}, B={b}")
            now = time.monotonic()
            if a == want_a and b == want_b:
                if stable_since is None:
                    stable_since = now
                if now - stable_since >= stable_for:
                    record(stage, a=a, b=b)
                    return
            else:
                if stable_since is not None:
                    record(stage + "-lost-roles", a=a, b=b)
                    raise AssertionError(f"{stage}: roles changed during observation: A={a}, B={b}")
            if now >= deadline:
                record(stage + "-timeout", a=a, b=b)
                raise AssertionError(f"{stage}: wanted A={want_a}, B={want_b}; got A={a}, B={b}")
            time.sleep(0.25)

    def wait_roles(stage, owner, state_b, stable_for=0):
        b_leaders = {selected} if owner == "B" else set()
        paused_b = {selected} if state_b == "pause" else set()
        wait_input_roles(stage, b_leaders, {selected}, paused_b, stable_for)

    def append_events(token):
        for p, key in keys.items():
            expected[p].append(token)
            if redis(p, "RPUSH", key, token) != len(expected[p]):
                raise AssertionError(f"source {key}: unexpected length after {token}")

    def wait_values(stage, paused=False):
        # A held input stays at its preceding prefix. The other two shards
        # must deliver their new events during the same observation window.
        want = dict(expected)
        if paused:
            want[selected] = expected[selected][:-1]
        deadline = time.monotonic() + 30
        while True:
            actual = {p: redis(target, "LRANGE", key, "0", "-1") for p, key in keys.items()}
            for p, items in actual.items():
                if items != want[p][:len(items)]:
                    raise AssertionError(f"{stage}: {keys[p]} = {items}, expected prefix of {want[p]}")
            if actual == want:
                record(stage, target=actual)
                return
            if time.monotonic() >= deadline:
                raise AssertionError(f"{stage}: expected {want}, got {actual}")
            time.sleep(0.2)

    def sync_counts(port=selected):
        info = subprocess.check_output(
            ["redis-cli", "-e", "--raw", "-p", str(port), "INFO", "stats"], text=True, timeout=5
        )
        fields = dict(line.split(":", 1) for line in info.splitlines() if ":" in line)
        return int(fields["sync_full"]), int(fields["sync_partial_ok"])

    def check_resume(stage, previous):
        current = sync_counts()
        record(stage, full=current[0], partial=current[1], previous=previous)
        if current[0] != previous[0] or current[1] <= previous[1]:
            raise AssertionError(f"{stage}: expected partial PSYNC at {address}; {previous} -> {current}")
        return current

    def handover_running(stage, from_http, new_owner, previous):
        api(from_http, "handover", address)
        wait_roles(stage + "-roles", new_owner, "run")
        append_events(stage)
        wait_values(stage + "-delivered")
        return check_resume(stage + "-partial-resync", previous)

    record("fixture", selected=address, keys=keys)
    wait_roles("initial", "A", "run")
    append_events("A-initial")
    wait_values("initial-delivery")
    baseline = sync_counts()
    healthy_b = handover_running("healthy-A-to-B", port_a, "B", baseline)
    initial = handover_running("healthy-B-to-A", port_b, "A", healthy_b)
    record("healthy-round-trip-PASS")
    api(port_b, "pause", address)
    wait_roles("only-B-follower-paused", "A", "pause")
    # Start at the current end so an earlier handover cannot satisfy this
    # handshake barrier. Keep checking the uninvolved inputs during the wait.
    with open(log_a, encoding="utf-8") as follower_log:
        follower_log.seek(0, 2)
        api(port_a, "handover", address)
        wait_roles("B-promoted-still-paused", "B", "pause")
        deadline = time.monotonic() + 30
        follower_id = f"[ReplicaFollower({address})]"
        while True:
            replies = [line for line in follower_log if follower_id in line
                       and "code is error : replica leader is not ready (pause)" in line]
            if replies:
                record("A-received-paused-reply", input=address, reply=replies[0].strip())
                break
            if time.monotonic() >= deadline:
                raise AssertionError(f"A did not receive a retryable reply for paused input {address}")
            wait_roles("waiting-for-paused-reply", "B", "pause")
            time.sleep(0.25)
    append_events("written-while-B-paused")
    wait_values("other-two-inputs-delivered", paused=True)
    # Keep the promoted input paused for the fixture's whole election lease.
    wait_roles("B-stays-paused-one-lease", "B", "pause", stable_for=6)
    wait_values("held-through-lease", paused=True)
    paused_counts = sync_counts()
    record("B-paused-psync", full=paused_counts[0], partial=paused_counts[1])
    if paused_counts != initial:
        raise AssertionError(f"paused input {address} reconnected: {initial} -> {paused_counts}")

    api(port_b, "resume", address)
    wait_roles("B-running", "B", "run")
    append_events("B-active")
    wait_values("B-caught-up")
    after_b = check_resume("B-partial-resync", paused_counts)

    handover_running("A-returned", port_b, "A", after_b)
    for p, key in keys.items():
        if redis(p, "LRANGE", key, "0", "-1") != expected[p]:
            raise AssertionError(f"source ledger changed on {key}: expected {expected[p]}")
    record("H02-PASS")

    def move_inputs(stage, from_http, requested, moving, b_leaders):
        before = {p: sync_counts(p) for p in keys}
        inputs = ",".join(f"127.0.0.1:{p}" for p in requested)
        record(stage + "-request", inputs=inputs, from_http=from_http, before=before)
        api(from_http, "handover", inputs)
        append_events(stage + "-requested")
        wait_input_roles(stage + "-roles", b_leaders, moving)
        append_events(stage + "-settled")
        wait_values(stage + "-delivered")

        after = {p: sync_counts(p) for p in keys}
        record(stage + "-psync", before=before, after=after, moving=sorted(moving))
        for p in keys:
            if p in moving:
                if after[p][0] != before[p][0] or after[p][1] <= before[p][1]:
                    raise AssertionError(f"{stage}: input {p} did not use partial PSYNC: {before[p]} -> {after[p]}")
            elif after[p] != before[p]:
                raise AssertionError(f"{stage}: unchanged input {p} reconnected: {before[p]} -> {after[p]}")

    first, second, third = sorted(keys)
    move_inputs("H05-two-to-B", port_a, [first, second], {first, second}, {first, second})
    # B owns first and second. A request naming first and third on B must
    # leave both the unrequested leader and the named follower in place.
    move_inputs("H05-mixed-back-to-A", port_b, [first, third], {first}, {second})
    move_inputs("H05-last-back-to-A", port_b, [second], {second}, set())
    record("H05-PASS")
    record("PASS")


if __name__ == "__main__":
    evidence, port_a, port_b, target, prefix, seed, log_a = sys.argv[1:]
    with open(evidence, "w", encoding="utf-8") as log:
        exercise(log, port_a, port_b, target, prefix, seed, log_a)
