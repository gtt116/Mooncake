"""Exercise KVCS-only reads through the vLLM multi-buffer store API.

Requires a CUDA Mooncake wheel, torch, a configured KVCS master and EFC.
Use --workers 2 to exercise independent spawned CUDA clients.
"""

import argparse
import json
import multiprocessing
import os
import statistics
import time
import uuid
from contextlib import ExitStack


def run_worker(args, rank):
    import torch
    from mooncake.store import MooncakeDistributedStore, ReplicateConfig

    if not torch.cuda.is_available():
        raise RuntimeError("This integration test requires a CUDA device")
    torch.cuda.set_device(rank % torch.cuda.device_count())
    os.environ["MOONCAKE_DFS_FS_ADAPTER"] = "kvcs-lowlevel"
    os.environ["MOONCAKE_KVCS_PROMOTE_ON_GET"] = "false"
    store = MooncakeDistributedStore()
    config = ReplicateConfig()
    config.replica_num = 0
    config.dfs_replica_num = 1
    keys = [f"mc-iov-{uuid.uuid4().hex}" for _ in range(2)]
    payloads = [os.urandom(args.bytes) for _ in keys]
    first = args.bytes // 3
    second = args.bytes - first
    offset = second + 16
    destinations = torch.empty((4, args.bytes + 64), dtype=torch.uint8, device="cuda")
    pointers = [[row.data_ptr() + offset, row.data_ptr() + 4] for row in destinations]
    sizes = [[first, second] for _ in pointers]
    elapsed = []
    with ExitStack() as cleanup:
        assert (
            store.setup(args.host, "P2PHANDSHAKE", 0, 16 << 20, "tcp", "", args.master)
            == 0
        )
        cleanup.callback(store.close)
        assert store.register_buffer(destinations.data_ptr(), destinations.numel()) == 0
        cleanup.callback(store.unregister_buffer, destinations.data_ptr())
        for key, payload in zip(keys, payloads):
            assert store.put(key, payload, config) == 0
            cleanup.callback(store.remove, key, True)
            (replica,) = store.get_replica_desc(key)
            assert not replica.is_memory_replica()
        for iteration in range(args.iterations + 2):
            order = (0, 1) if iteration % 2 else (1, 0)
            destinations.fill_(0xA7)
            torch.cuda.synchronize()
            reads = [
                keys[order[0]],
                keys[0] + "-missing",
                keys[order[1]],
                keys[order[0]],
            ]
            start = time.perf_counter()
            counts = store.batch_get_into_multi_buffers(reads, pointers, sizes)
            duration = time.perf_counter() - start
            assert (
                counts[0] == counts[2] == counts[3] == args.bytes and counts[1] < 0
            ), counts
            if iteration >= 2:
                elapsed.append(duration)
            for row, index in zip(
                destinations.cpu(), (order[0], None, order[1], order[0])
            ):
                expected = bytearray([0xA7]) * row.numel()
                if index is not None:
                    expected[offset : offset + first] = payloads[index][:first]
                    expected[4 : 4 + second] = payloads[index][first:]
                assert row.numpy().tobytes() == expected
    print(
        json.dumps(
            {
                "worker": rank,
                "bytes_per_key": args.bytes,
                "iterations": args.iterations,
                "median_ms": statistics.median(elapsed) * 1000,
                "min_ms": min(elapsed) * 1000,
                "max_ms": max(elapsed) * 1000,
                "iov": os.getenv("MOONCAKE_KVCS_IOV_READ", "false"),
                "pin": os.getenv("MOONCAKE_KVCS_PIN_GET_IOV", "true"),
                "result": "PASS",
            }
        ),
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True)
    parser.add_argument("--master", required=True)
    parser.add_argument("--bytes", type=int, default=8192)
    parser.add_argument("--iterations", type=int, default=10)
    parser.add_argument("--workers", type=int, default=1)
    args = parser.parse_args()
    if not __debug__ or args.bytes < 3 or args.iterations < 1 or args.workers < 1:
        parser.error("Enable assertions; bytes >= 3, iterations >= 1, workers >= 1")
    context = multiprocessing.get_context("spawn")
    processes = [
        context.Process(target=run_worker, args=(args, rank))
        for rank in range(args.workers)
    ]
    for process in processes:
        process.start()
    for process in processes:
        process.join()
    if any(process.exitcode != 0 for process in processes):
        raise SystemExit("KVCS GPU worker failed")


if __name__ == "__main__":
    main()
