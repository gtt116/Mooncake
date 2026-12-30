"""Run with python3 scripts/ci/kvcs/test.py on a Linux Docker host."""

import base64
import contextlib
import ctypes
import fnmatch
import json
import os
import re
import secrets
import select
import signal
import socket
import subprocess as sp
import sys
import threading
import time
import urllib.request
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path

HERE = Path(__file__).resolve().parent
MODE = os.getenv("MODE", "kvcs")
HA = ("log", "snapshot")
VALUE = bytes(range(256)) * 256
RPC_TIMEOUT: int = -901
MIXED_LEASE_MS = 5000


def mixed_value(key: str) -> bytes:
    tag = key.encode()
    return tag + VALUE[len(tag) : -len(tag)] + tag


def wait(check, timeout=30):
    end = time.monotonic() + timeout
    while not (result := check()):
        if time.monotonic() >= end:
            raise TimeoutError(check)
        time.sleep(0.1)
    return result


def setup():
    # Master + two clients + a probe, including ring/encoding headroom.
    entries = int(os.environ["MOONCAKE_KVCS_MAX_KEYS_PER_BATCH"])
    size = int(os.environ["MOONCAKE_KVCS_MAX_VALUE_SIZE"])
    shm = os.statvfs("/dev/shm")
    assert shm.f_blocks * shm.f_frsize >= 4 * (8 + 8 + 1) * entries * (size + 4096)
    ip = socket.gethostbyname(socket.gethostname())
    os.environ["MC_IP"] = ip
    if MODE == "pressure":
        os.environ["MOONCAKE_KVCS_MOUNTPOINT_INDEX"] = "0"
    if MODE != "ssd":
        os.environ.update(
            MOONCAKE_DFS_FS_ADAPTER="kvcs-lowlevel",
            MOONCAKE_DFS_SINGLE_TENANT="true",
            MOONCAKE_KVCS_PROMOTION_THRESHOLD="2" if MODE == "pressure" else "0",
        )
    return ip


def master() -> None:
    if os.environ["MOONCAKE_HOST_ID"] == "b" and MODE not in HA:
        os.execlp("sleep", "sleep", "infinity")
    ip = setup()
    args = [
        "mooncake_master",
        f"--rpc_address={ip}",
        "--rpc_port=50051",
        "--rpc_thread_num=4",
        f"--metrics_host={ip}",
        "--metrics_port=9003",
        "--enable_metric_reporting=true",
        f"--default_kv_lease_ttl={MIXED_LEASE_MS if MODE == 'mixed' else 200}",
    ]
    if MODE in HA:
        args += [
            "--enable_ha=true",
            "--ha_backend_type=etcd",
            "--ha_backend_connstring=etcd:2379",
            "--enable_oplog=true",
            "--oplog_poll_interval_ms=100",
            "--ha_leader_lease_ttl_sec=4",
            "--cluster_id=" + os.environ["MC_STORE_CLUSTER_ID"] + MODE,
        ]
    if MODE == "snapshot":
        args += [
            "--enable_oplog_snapshot=true",
            "--snapshot_object_store_type=local",
            "--snapshot_interval_seconds=3",
        ]
    if MODE == "ssd":
        args += ["--enable_offload=true", "--offload_on_evict=true"]
    if MODE in ("ssd", "pressure"):
        args += ["--eviction_high_watermark_ratio=0.05", "--eviction_ratio=0.02"]
    os.execvp(args[0], args)


def client(node: str, memory: str) -> None:
    # Keep native logs off the JSON pipe.
    output = os.fdopen(os.dup(1), "w", buffering=1)
    os.dup2(2, 1)
    ip = setup()
    from mooncake import store

    s = store.MooncakeDistributedStore()
    master_addr = socket.gethostbyname(node) + ":50051"
    options: dict[str, str | bool] = {}
    if MODE == "ssd" and int(memory):
        os.environ["MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR"] = (
            "file_per_key_storage_backend"
        )
        Path("/tmp/ssd").mkdir(exist_ok=True)
        options.update(enable_ssd_offload=True, ssd_offload_path="/tmp/ssd")
    assert (
        s.setup(
            ip,
            "P2PHANDSHAKE",
            int(memory) << 20,
            32 << 20,
            "tcp",
            "",
            master_addr,
            **options,
        )
        == 0
    )

    def replicas(key):
        desc = s.get_replica_desc(key)
        assert all(r.status == store.ReplicaStatus.COMPLETE for r in desc), key
        return "".join(
            sorted(
                "M"
                if r.is_memory_replica()
                else "L"
                if r.is_local_disk_replica()
                else "D"
                if r.is_disk_replica()
                else "K"
                for r in desc
            )
        )

    done = threading.Event()

    def traffic(key):
        n = 0
        while not done.is_set():
            assert s.get(key) == VALUE, key
            n += 1
        return n

    def mixed_get(keys: list[str], timeout: bool) -> None:
        size = len(VALUE)
        half = size // 2
        buf = ctypes.create_string_buffer(len(keys) * size)
        ptr = ctypes.addressof(buf)
        addrs = [
            [ptr + i * half, ptr + (i + len(keys)) * half] for i in range(len(keys))
        ]
        assert s.register_buffer(ptr, len(buf)) == 0
        try:
            result = s.batch_get_into_multi_buffers(
                keys, addrs, [[half, half]] * len(keys)
            )
            assert len(result) == len(keys), result
            for i, k in enumerate(keys):
                expired = timeout and i > 0
                assert result[i] == (RPC_TIMEOUT if expired else size), (k, result)
                data = b"".join(ctypes.string_at(p, half) for p in addrs[i])
                assert data == (bytes(size) if expired else mixed_value(k)), k
        finally:
            assert s.unregister_buffer(ptr) == 0

    for line in sys.stdin:
        op, key, *args = json.loads(line)
        if op in ("put", "reject", "put_mixed"):
            cfg = store.ReplicateConfig()
            cfg.replica_num, cfg.dfs_replica_num = args[:2]
            if len(args) > 2:
                cfg.dfs_soft_pin_ttl_ms = args[2]
            value = mixed_value(key) if op == "put_mixed" else VALUE
            assert s.put(key, value, cfg) == (-1601 if op == "reject" else 0), key
        elif op in ("mixed", "timeout"):
            mixed_get(key, op == "timeout")
            print("true", file=output)
            continue
        elif op == "mode":
            url = f"http://{node}:9003/api/v1/kvcs/circuit_breaker?mode={key}"
            with urllib.request.urlopen(
                urllib.request.Request(url, method="PUT"), timeout=5
            ) as res:
                assert res.status == 200
            print("true", file=output)
            continue
        elif op == "traffic":
            pool = ThreadPoolExecutor(1)
            running = pool.submit(traffic, key)
        elif op == "drain":
            done.set()
            count = running.result(timeout=10)
            print("concurrent gets", count, file=sys.stderr)
            assert count > 0
            pool.shutdown()
        elif op == "hot":
            with ThreadPoolExecutor(4) as pool:
                assert all(data == VALUE for data in pool.map(s.get, [key] * 8))
        elif op == "get":
            assert s.get(key) == VALUE, key
        elif op == "recover":
            # The local breaker follows the next worker exchange with Master.
            assert wait(lambda: s.get(key), timeout=2) == VALUE, key
        elif op == "miss":
            assert not s.get(key), key
        elif op == "remove":
            assert s.remove(key, True) == 0 and s.is_exist(key) == 0, key
        elif op == "kill":
            os.kill(os.getpid(), signal.SIGKILL)
        else:
            assert op == "state"
        print(json.dumps(replicas(key)), file=output)
    done.set()
    assert s.close() == 0


def compose(*args, check=True, timeout=60):
    result = sp.run([*COMMAND, *args], stdout=sp.PIPE, stderr=LOG, timeout=timeout)
    if check:
        result.check_returncode()
    return result.stdout


def admin(node, path="health"):
    return compose(
        "exec",
        "-T",
        node,
        "python3",
        "-c",
        "import sys,urllib.request; print(urllib.request.urlopen(sys.argv[1],timeout=2).read().decode())",
        f"http://{node}:9003/{path}",
        check=False,
    ).decode()


def start(mode: str, *nodes: str) -> None:
    if (
        os.getenv("MODE") in (*HA, "kvcs", "pressure", "mixed")
        and mode != os.environ["MODE"]
    ):
        with (folder / (os.environ["MODE"] + "-masters.log")).open("ab") as out:
            sp.run([*COMMAND, "logs", "a", "b"], stdout=out, timeout=30, check=True)
    os.environ["MODE"] = mode
    compose("up", "-d", "--wait", "--wait-timeout", "60", *nodes, timeout=90)
    for node in nodes:
        if node == "a" or mode in HA and node == "b":
            state = "serving" if node == "a" else "standby"

            def ready():
                data = admin(node)
                return data and json.loads(data)["ha_state"] == state

            wait(ready)


@contextlib.contextmanager
def peer(
    node: str, memory: int = 0, leader: str = "a", **env: str | int
) -> Iterator[Callable[..., str | bool | None]]:
    args = [
        *COMMAND,
        "exec",
        "-T",
        *(f"--env={name}={value}" for name, value in env.items()),
        node,
        "python3",
        "/test.py",
        "client",
        leader,
        str(memory),
    ]
    with sp.Popen(args, stdin=sp.PIPE, stdout=sp.PIPE, stderr=LOG, text=True) as proc:
        assert proc.stdin is not None
        killed = False

        def call(op, key, *params):
            nonlocal killed
            print(node, op, key, params, file=LOG, flush=True)
            print(json.dumps([op, key, *params]), file=proc.stdin, flush=True)
            if op == "kill":
                killed = True
                return
            assert select.select([proc.stdout], [], [], 40)[0], (op, key)
            line = proc.stdout.readline()
            assert line, (node, op, key)
            print(node, key, line.strip(), file=LOG, flush=True)
            return json.loads(line)

        try:
            yield call
        finally:
            proc.stdin.close()
            try:
                status = proc.wait(20)
            except sp.TimeoutExpired:
                proc.kill()
                raise
        assert status == (137 if killed else 0), node


def query(cmd, *flags):
    result = json.loads(
        compose(
            "exec",
            "-T",
            "kvcs-go",
            "kvcs-go",
            "client",
            cmd,
            "--addr",
            "127.0.0.1:9200",
            *flags,
        )
    )
    assert result["status"]["code"] == "KVCS_API_STATUS_CODE_OK", result
    return result


def encoded(key):
    return "mc1:" + key.encode().hex()


def decode_bytes_field(value: str) -> bytes:
    if value in ("online", "offline") or value.startswith("efc-"):
        return value.encode()
    try:
        return base64.b64decode(value, validate=True)
    except Exception:
        return value.encode()


def location(name):
    (item,) = query("key-query", "--ns", "ll", "--key", name)["results"]
    code = item["status"]["code"]
    if code == "KVCS_API_STATUS_CODE_NOT_FOUND":
        return None
    assert code == "KVCS_API_STATUS_CODE_OK" and int(item["totalSize"]) == len(
        VALUE
    ), item
    (shard,) = item["shards"]
    (replica,) = shard["replicas"]
    return decode_bytes_field(replica["nodeId"]).decode().split(":")[0]


def direct(node, name, missing=False):
    result = sp.run(
        [*COMMAND, "exec", "-T", node, "kvcs_cli", "get", "--low-level", "--key", name],
        capture_output=True,
        timeout=35,
    )
    if missing and result.returncode:
        assert b"ENOENT" in result.stderr, result.stderr
        return True
    assert result.returncode == 0 and result.stdout == VALUE, result.stderr
    return not missing


def gets(node, key):
    tag = f"ll:{encoded(key)}:0".encode()
    return sum(
        b"batch done:" in row and b"batch_id=G-" in row and tag in row
        for row in compose("logs", "efc-" + node).splitlines()
    )


@contextlib.contextmanager
def paused(service: str) -> Iterator[None]:
    compose("pause", service)
    try:
        yield
    finally:
        compose("unpause", service)


def overlap() -> None:
    start("mixed", "a", "b")
    hot, cold = PROJECT + "-memory", PROJECT + "-remote"
    with peer("b", 32) as put, ThreadPoolExecutor(1) as pool:
        assert put("put_mixed", hot, 1, 1) == "KM"
        assert put("put_mixed", cold, 0, 1) == "K"
        assert wait(lambda: location(encoded(cold))) == "efc-b"
        for serial in (False, True):
            env = {"MOONCAKE_KVCS_PARALLEL_GET": "false"} if serial else {}
            with peer("a", 0, GLOG_vmodule="client_service=1", **env) as read:
                before = gets("a", cold) + 1
                read("mixed", [hot, cold])
                wait(lambda: gets("a", cold) == before)
                log = Path(LOG.name)
                offset = log.stat().st_size
                submitted = f"Submitted transfer for key {hot}".encode()
                completed = f"Transfer completed successfully for key: {hot}".encode()
                # Hold both tiers until MEMORY is in flight, then release only KVCS.
                with paused("b"):
                    with paused("efc-a"):
                        pending = pool.submit(read, "mixed", [hot, cold])
                        wait(lambda: submitted in log.read_bytes()[offset:], 2)
                    if not serial:
                        wait(lambda: gets("a", cold) == before + 1, 2)
                        wait(
                            lambda: b"DFS batch read finished"
                            in log.read_bytes()[offset:],
                            2,
                        )
                    during = gets("a", cold) - before
                    assert during == int(not serial) and not pending.done(), during
                pending.result(timeout=5)
                wait(lambda: gets("a", cold) == before + 1)
                events = log.read_bytes()[offset:]
                memory_done = events.index(completed)
                kvcs_done = events.index(b"DFS batch read finished")
                assert (memory_done < kvcs_done) == serial
                mode = "serial" if serial else "default"
                print(
                    f"PASS {mode} KVCS reads while MEMORY paused={during}", flush=True
                )

                # Both reads must succeed even if KVCS outlives the lookup lease.
                offset = log.stat().st_size
                with paused("efc-a"):
                    pending = pool.submit(read, "mixed", [hot, cold])
                    wait(lambda: completed in log.read_bytes()[offset:], 2)
                    time.sleep(MIXED_LEASE_MS / 1000 + 0.2)
                    assert not pending.done()
                pending.result(timeout=5)
                wait(lambda: gets("a", cold) == before + 2)
                print(f"PASS {mode} mixed GET across lease expiry", flush=True)


def cold():
    def registered():
        return {
            decode_bytes_field(n["nodeId"])
            for n in query("node-list").get("nodes", [])
            if n["isPlacementCandidate"]
            and int(n["totalBytes"]) > 0
            and decode_bytes_field(n["nodeStatus"]) == b"online"
        } == {b"efc-a:22101", b"efc-b:22102"}

    wait(registered)
    expected_efc_ver = f"v{os.environ.get('KVCS_IMAGE_VERSION', '1.0.2')}".encode()
    for node in ("efc-a", "efc-b"):
        assert re.search(rb"pool\.enabled\s+= true", compose("logs", node))
        assert expected_efc_ver in compose("exec", "-T", node, "kvcs_cli", "--version")
    for node in "ab":
        key = PROJECT + "-cold-" + node
        name = encoded(key)
        with peer(node) as put:
            assert put("put", key, 0, 1) == "K"
        owner = wait(lambda: location(name))
        assert owner == "efc-" + node, owner
        print(key, name, "owner", owner, file=LOG)
        direct(owner, name)
        remote = "b" if owner == "efc-a" else "a"
        with peer(remote) as read:
            assert read("state", key) == "K"
            before = gets(remote, key)
            assert read("get", key) == "K"
            wait(lambda: gets(remote, key) > before)
            assert not read("remove", key)
            wait(lambda: location(name) is None)
            for efc in ("efc-a", "efc-b"):
                wait(lambda: direct(efc, name, missing=True))
        print(f"PASS {owner} -> efc-{remote} cold read + remove", flush=True)


def metric(node, name):
    data = admin(node, "metrics")
    value = re.search(rf"^{name} (\d+)$", data, re.M)
    assert value, name
    return int(value[1])


def departure():
    for kill in (False, True):
        key = PROJECT + "-exit-" + str(kill)
        with peer("b") as read:
            with peer("a", 32) as write:
                assert "M" in write("put", key, 1, 0)
                wait(lambda: write("state", key) == "KM")
                assert read("get", key) == "KM"
                if kill:
                    write("kill", key)
                else:
                    read("traffic", key)
            wait(lambda: read("state", key) == "K")
            if not kill:
                read("drain", key)
            assert read("get", key) == "K"
        # A segment is available for promotion, but the threshold is zero.
        with peer("b", 32) as restarted:
            assert restarted("hot", key) == "K"
            assert restarted("get", key) == "K"
            restarted("remove", key)


def pressure(ssd=False):
    start("ssd" if ssd else "pressure", "a", "b")
    with peer("a", 16) as put, peer("b") as read:
        if not ssd:
            hot = PROJECT + "-hot"
            assert put("put", hot, 0, 1, 60000) == "K"
            read("hot", hot)
            wait(lambda: put("state", hot) == "KM")
            before = gets("b", hot)
            assert before and read("get", hot) == "KM"
            assert gets("b", hot) == before
            put("remove", hot)
        keys = [PROJECT + ("-ssd-" if ssd else "-pin-") + str(i) for i in range(24)]
        for k in keys:
            if ssd:
                assert put("put", k, 1, 0) in ("M", "LM", "L")
            else:
                assert put("put", k, 1, 1, 60000) in ("KM", "K")
        # Descriptor queries renew leases and can prevent the eviction under test.
        wait(lambda: metric("a", "master_allocated_bytes") <= 12 * len(VALUE))
        tier = "L" if ssd else "K"
        key = next(k for k in keys if put("state", k) == tier)
        assert read("get", key) == tier
        assert not read("remove", key)


def reconcile():
    start("kvcs", "a", "b")
    key = PROJECT + "-missing"
    name = encoded(key)
    with peer("a") as write, peer("b") as read:
        assert write("put", key, 0, 1) == "K"
        node = wait(lambda: location(name))
        direct(node, name)
        compose("exec", "-T", node, "kvcs_cli", "delete", "--low-level", "--key", name)
        wait(lambda: location(name) is None)
        assert read("state", key) == "K"
        read("miss", key)
        wait(lambda: not read("state", key))
        assert write("put", key, 0, 1) == "K"
        assert read("get", key) == "K"
        read("remove", key)


def breaker():
    cold_key, both, new = [PROJECT + suffix for suffix in ("-hidden", "-both", "-new")]
    with peer("a", 32) as a, peer("b") as b:
        assert a("put", cold_key, 0, 1) == "K"
        assert a("put", both, 1, 1) == "KM"
        assert b("get", cold_key) == "K"
        assert location(encoded(both))
        a("mode", "force_open")
        wait(lambda: not b("state", cold_key))
        before = gets("b", cold_key)
        assert not b("miss", cold_key)
        assert gets("b", cold_key) == before
        assert b("get", both) == "M"
        assert not a("reject", new, 0, 1)
        assert a("put", new, 1, 0) == "M"
        assert not a("remove", both)
        assert location(encoded(both))
        a("mode", "auto")
        wait(lambda: b("state", cold_key) == "K")
        wait(lambda: location(encoded(both)) is None)
        assert b("recover", cold_key) == "K"
        wait(lambda: gets("b", cold_key) == before + 1)
        assert a("get", new) == "M" and not location(encoded(new))
        a("remove", cold_key)


def get_timeout() -> None:
    start("mixed", "a", "b")
    # One reporting node and more than the 20 calls required for auto isolation.
    cold = [f"{PROJECT}-timeout-{i}" for i in range(24)]
    with peer("b") as put:
        for key in cold:
            assert put("put_mixed", key, 0, 1) == "K"
    assert wait(lambda: location(encoded(cold[0]))) == "efc-b"

    def check_healthy(read: Callable[..., str | bool | None], marker: str) -> None:
        # The offload completes only after the worker reports the timeouts.
        assert read("put", marker, 1, 0) in ("M", "KM")
        wait(lambda: read("state", marker) == "KM", 5)
        assert read("state", cold[0]) == "K"

    # A single SDK batch can hit the 1 ms ring guard before any disk I/O.
    with peer(
        "a",
        32,
        MOONCAKE_KVCS_GET_TIMEOUT_MS=1,
        MOONCAKE_KVCS_MAX_KEYS_PER_BATCH=len(cold),
    ) as read:
        hot = PROJECT + "-short"
        assert read("put_mixed", hot, 1, 1) == "KM"
        read("mode", "auto")
        read("timeout", [hot, *cold])
        check_healthy(read, hot + "-marker")
        assert not gets("a", cold[0])
        assert b"KVCS isolated=1" not in compose("logs", "a")
        read("mode", "off")
        print("PASS 1 ms foreground budget without isolation or EFC reads", flush=True)

    for cause, budget, operation in (("foreground", 200, 3000), ("sdk", 3000, 200)):
        hot = PROJECT + "-" + cause
        with peer(
            "a",
            32,
            MOONCAKE_KVCS_GET_TIMEOUT_MS=budget,
            MOONCAKE_KVCS_OPERATION_TIMEOUT_MS=operation,
        ) as read:
            assert read("put_mixed", hot, 1, 1) == "KM"
            read("mixed", [hot, cold[0]])
            before = gets("a", cold[1])
            read("mode", "auto")
            with paused("efc-a"):
                begin = time.monotonic()
                read("timeout", [hot, *cold])
                elapsed = time.monotonic() - begin
            assert 0.15 <= elapsed < 2, elapsed
            wait(lambda: gets("a", cold[1]) > before)
            if cause == "foreground":
                check_healthy(read, PROJECT + "-marker")
                read("mixed", [hot, *cold])
            else:
                wait(lambda: not read("state", cold[0]), 5)
                assert read("state", hot) == "M"
            isolated = b"KVCS isolated=1" in compose("logs", "a")
            assert isolated == (cause == "sdk"), cause
            read("mode", "off")
            print(
                f"PASS {cause} timeout in {elapsed:.3f}s isolated={isolated}",
                flush=True,
            )


def failover(mode):
    start(mode, "etcd", "a")
    start(mode, "b")
    first, delta = [PROJECT + "-" + mode + suffix for suffix in ("-first", "-delta")]
    with peer("a") as put:
        assert put("put", first, 0, 1, 60000) == "K"
        if mode == "snapshot":
            wait(lambda: metric("b", "ha_snapshot_count"))
            compose("kill", "-s", "SIGKILL", "b")
        assert put("put", delta, 0, 1) == "K"
        if mode == "snapshot":
            start(mode, "b")
    seq = metric("a", "ha_writer_durable_sequence")
    assert seq > 0
    print(mode, "durable sequence", seq, file=LOG)
    wait(lambda: metric("b", "ha_oplog_applied_sequence_id") == seq)
    if mode == "snapshot":
        snapshots = re.findall(
            rb"snapshot_seq=(\d+) applied_seq=(\d+)", compose("logs", "b")
        )
        base, high = map(int, snapshots[-1])
        assert 0 < base < high <= seq, snapshots
        print("snapshot", base, "replayed to", high, file=LOG)
    old = json.loads(admin("a"))["view_version"]
    compose("kill", "-s", "SIGKILL", "a")
    wait(lambda: json.loads(admin("b"))["ha_state"] == "serving")
    assert json.loads(admin("b"))["view_version"] > old
    with peer("b", leader="b") as read:
        for key in (first, delta):
            assert read("state", key) == "K"
            assert read("get", key) == "K"
            read("remove", key)
            wait(lambda: not location(encoded(key)))


# Every filter must match a passing test. Keep timing and fault injection
# isolated from the processes using the real SDK.
def gtest(group, binary, names, full=False):
    tests = names.split()
    extra = []
    if full:
        extra = [
            "-e",
            "MOONCAKE_DFS_FS_ADAPTER=kvcs-lowlevel",
            "-e",
            "MOONCAKE_DFS_SINGLE_TENANT=true",
            "-e",
            "MOONCAKE_KVCS_MAX_PENDING_TASKS=1",
        ]
    case = binary + ("-full" if full else "")
    with (folder / (f"{group}-{case}.log")).open("w") as out:
        sp.run(
            [
                *COMMAND,
                "run",
                "--rm",
                "-T",
                "--no-deps",
                *extra,
                "checks",
                binary + "_test",
                "--gtest_filter=" + ":".join(tests),
            ],
            check=True,
            timeout=240,
            stdout=out,
            stderr=sp.STDOUT,
        )
    data = Path(out.name).read_text(errors="replace")
    passed = re.findall(r"^\[ +OK \] (\S+)", data, re.M)
    assert not re.search(r"^\[ +SKIPPED \]", data, re.M), case
    for pattern in tests:
        assert fnmatch.filter(passed, pattern), (case, pattern)
    print(f"PASS {case} ({len(passed)} tests)", flush=True)


def groups(stages):
    def group(number, label):
        stages.append((f"{number}/9 {label}", time.monotonic()))
        print(f"[{number}/9] {label}", flush=True)
        return partial(gtest, number)

    test = group(1, "mountpoints")
    test("distributed_storage_config", "*Kvcs*")
    test(
        "kvcs_object_storage_adapter",
        "KvcsCapacityProviderTest.* *.SingleIndexDefaultsToZero *.OfficialMockSingleValueRoundTrip",
    )
    test = group(2, "query before write")
    test(
        "kvcs_object_storage_adapter",
        "*.QueryBeforePutAndRecheckConflict *.PutReusesAndKeepsErrorsIsolated",
    )
    test(
        "dfs_sync_client",
        "*.FailedQueriesNeverDeleteExistingObjects *.MixedUpsertOnlyWritesMisses *.BatchSyncAndImmutableUpsert",
    )
    test = group(3, "offload, shutdown and mixed GET overlap")
    test(
        "kvcs_object_storage_adapter",
        "KvcsBatchWindowTest.* *.OfficialMockWorkerDefaultsAndOverrides *.OfficialMockWindowedRead *.OfficialMockWindowedWrite *.ValidatesWriteWindowIndependently *.RejectsInvalidReadWindow",
    )
    test(
        "master_service",
        "*.KvcsAsyncWrite* *.KvcsLimits* *.KvcsDefaultQueue* *.KvcsFlags*",
    )
    test(
        "dfs_sync_client",
        "*.WorkerHonors* *.SyncSwitch* *.CloseUnmounts* *.CloseDrains* "
        "ParallelGet/KvcsMultiBufferGetTest.*",
    )
    departure()
    overlap()
    test = group(4, "eviction and promotion")
    test("master_service", "*.KvcsCapacityWatermark* *.KvcsPromotes*")
    test("dfs_sync_client", "*.AsyncOffloadSurvives*")
    test = group(5, "DFS soft pin")
    test("master_service", "*.KvcsOnlySoftPin* *.KvcsSoftPin*")
    pressure()
    test = group(6, "same-key recreation")
    test("master_service", "*.KvcsLateFinalize* *.KvcsMiss* *.KvcsOldDelete*")
    test("dfs_sync_client", "*.RemoveDuringOffload*")
    reconcile()
    test = group(7, "circuit breaker and GET timeouts")
    test("master_service", "*.KvcsAuto* *.KvcsForceOpen* *.KvcsTwoNodes*")
    test("dfs_sync_client", "*.TimeoutPreserves* KvcsTieringClientTest.Foreground*")
    breaker()
    get_timeout()
    test = group(8, "HA and OpLog")
    test("master_service", "*.KvcsRecovers* *.KvcsStandbyRestore* *.KvcsStorageMode*")
    test(
        "master_service_ha",
        "*.KvcsRestoreRechecks* *.KvcsRestoreMiss* *.KvcsExpired* *.KvcsPutAndRemove* *.KvcsSyncWrite*",
    )
    test("oplog_applier", "*.KvcsState*")
    for mode in HA:
        failover(mode)
    test = group(9, "memory, DFS, SSD and shared paths")
    for full in (False, True):
        test(
            "client_integration",
            "*.BasicPutGetOperations *.ReplicaCopyAndMoveOperations",
            full,
        )
        test("master_service", "*.UnmountSegmentHides* *.UnmountSegmentKeeps*", full)
    test("master_service_ha", "*.CopyEndVisible* *.MoveEndHides* *.KvcsFullQueue*")
    test("dfs_sync_client", "DfsSyncClientTest.DfsOnlyPutGetRemoveAndReput")
    test("master_service_ssd", "*.EvictDiskReplicaDecrementsFileCacheNums")
    pressure(ssd=True)


def loops():
    return [
        p
        for p in Path("/sys/block").glob("loop*/loop/backing_file")
        if f"/disks/{PROJECT}-efc-" in p.read_text()
    ]


def prepare_image():
    if image := os.getenv("KVCS_TEST_IMAGE"):
        sp.run(["docker", "tag", image, PROJECT + "-mooncake"], check=True)
        return
    build = [
        "--build-arg=" + var
        for var in ("BASE_IMAGE", "BUILD_BASE", "BUILD_JOBS", "CMAKE_ARGS")
        if var in os.environ
    ]
    sp.run([*COMMAND, "build", *build, "a"], check=True, timeout=3600)


def write_summary(stages):
    if path := os.getenv("GITHUB_STEP_SUMMARY"):
        ends = [start for _, start in stages[1:]] + [time.monotonic()]
        with open(path, "a") as out:
            print("| Dual EFC | Duration |\n| --- | ---: |", file=out)
            for (label, start), end in zip(stages, ends):
                print(f"| {label} | {end - start:.1f} s |", file=out)


def main():
    prepare_image()
    stages = [("Startup and bidirectional cold reads", time.monotonic())]
    try:
        start("kvcs", "a", "b")
        assert len(loops()) == 4
        cold()
        groups(stages)
    finally:
        stages.append(("Cleanup", time.monotonic()))
        LOG.flush()
        with (folder / "services.log").open("wb") as logs:
            sp.run([*COMMAND, "logs", "--no-color"], stdout=logs, timeout=60)
        ids = sp.check_output(
            [
                "docker",
                "ps",
                "-aq",
                "--filter",
                "label=com.docker.compose.project=" + PROJECT,
                "--filter",
                "label=com.docker.compose.oneoff=True",
            ]
        ).split()
        if ids:
            sp.run(["docker", "rm", "-f", *ids], check=True)
        compose("--profile", "*", "down", "-v", "--remove-orphans", timeout=120)
        wait(lambda: not loops())
        sp.run(["docker", "image", "rm", PROJECT + "-mooncake"], check=True)
        write_summary(stages)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions must be enabled")
    if sys.argv[1:] == ["master"]:
        master()
    elif len(sys.argv) > 1:
        assert sys.argv[1] == "client"
        client(*sys.argv[2:])
    else:
        PROJECT = "mc-kvcs-" + secrets.token_hex(4)
        COMMAND = ["docker", "compose", "-p", PROJECT, "-f", str(HERE / "compose.yaml")]
        folder = HERE.parents[2] / "build" / PROJECT
        folder.mkdir(parents=True)
        print(f"Logs: {folder}", flush=True)
        with (folder / "test.log").open("w") as LOG:
            main()
        print("PASS 9/9 groups and cleanup", flush=True)
