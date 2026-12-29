# KVCacheStore Low Level backend

Set `MOONCAKE_DFS_FS_ADAPTER=kvcs-lowlevel` on the Master, standby and
clients. Use a single tenant and the same storage namespace on every EFC
node. Build with KVCS SDK 0.6.0 or newer. The disk backend exposes one
logical DFS replica. Its lifetime is independent of the client that wrote it.

## Write and read semantics

A successful default Put commits memory. The Master schedules a background
write on a client holding the data. A full queue, unavailable storage or loss
of the last source can leave the object without a DFS replica. Request
`dfs_replica_num=1` or enable synchronous writes to require DFS before success.
Use `replica_num=0, dfs_replica_num=1` for DFS only.

**A key always identifies the same bytes**, including across Upsert, Remove
and recreation. The adapter probes `mc1:<hex(logical_key)>` via
`kvcs_ll_batch_size` when supported by the loaded SDK/EFC (falling back to
`kvcs_ll_batch_query` on older SDKs or unsupported backends) and writes only
confirmed misses or size-mismatched / corrupt-header entries so EFC can evict
incomplete chunks or reject real size conflicts. A concurrent create is queried
again. A delete already sent before recreation may cause a cache miss. A
confirmed miss removes the observed replica, preserving any memory copies.
Storage errors alone do not invalidate a committed replica.

The Master evicts DFS independently of DRAM. Capacity comes from the selected
`kvcs_ll_mp_stat` row. Index 0 denotes the whole pool. The existing DFS
eviction switch, interval and watermarks apply. A positive
`ReplicateConfig.dfs_soft_pin_ttl_ms` protects only the DFS copy from normal
watermark eviction, starting at publication. The existing soft-pin fallback
policy still applies. Successful foreground DFS reads can promote a hot
object to DRAM while keeping DFS.

## Settings

| Variable | Default | Scope |
| --- | --- | --- |
| `MOONCAKE_KVCS_MOUNTPOINT_INDEX` | `0` | All processes, one unsigned 32-bit index |
| `MOONCAKE_KVCS_SYNC_WRITE` | `false` | Client |
| `MOONCAKE_KVCS_PARALLEL_GET` | `true` | Client, overlap MEMORY transfers with KVCS reads in `batch_get_into_multi_buffers`. Set to `false` to finish MEMORY first. |
| `MOONCAKE_KVCS_PIPELINE_H2D` | `true` | Client, overlap KVCS reads with GPU copies in `batch_get_into_multi_buffers`. Requires more than one SDK sub-batch, distinct keys, disjoint device buffers and object checksums disabled. Mixed MEMORY/KVCS hits keep the original scatter order. Set to `false` before client startup to wait for all reads before copying. |
| `MOONCAKE_KVCS_GET_TIMEOUT_MS` | `0` | Client, optional foreground batch GET budget in milliseconds. Zero uses the SDK timeout alone. A valid KVCS read can finish after its lookup lease expires. |
| `MOONCAKE_KVCS_MAX_PENDING_TASKS` | 16384 | Master, queued and dispatched offloads and promotions |
| `MOONCAKE_KVCS_MAX_PENDING_BYTES` | 2147483648 (2 GiB) | Master, total pending bytes. Client, byte credit per poll |
| `MOONCAKE_KVCS_MAX_TASKS_PER_BATCH` | 32 | Master, tasks returned by one poll |
| `MOONCAKE_KVCS_PROMOTION_THRESHOLD` | `2` | Master, zero disables promotion |
| `MOONCAKE_KVCS_PROMOTION_WINDOW_SEC` | `60` | Master |
| `MOONCAKE_KVCS_CIRCUIT_BREAKER` | `off` | Master, also accepts `auto` and `force_open` |
| `MOONCAKE_KVCS_EFC_SOCKET` | `/var/run/kvcs/efc-grpc.sock` | SDK |
| `MOONCAKE_KVCS_MAX_VALUE_SIZE` | 4 MiB | SDK |
| `MOONCAKE_KVCS_MAX_KEY_SIZE` | 256 bytes | SDK, after encoding |
| `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` | 8 | SDK |
| `MOONCAKE_KVCS_READ_WINDOW` | 8 | Client, concurrent GET sub-batches per read (0–256, 0 or 1 runs serially) |
| `MOONCAKE_KVCS_WRITE_WINDOW` | 8 | Client, concurrent PUT sub-batches per write (0–256, 0 or 1 runs serially) |
| `MOONCAKE_KVCS_GET_WORKERS` | 8 | SDK GET workers per client (non-negative, 0 uses the SDK default) |
| `MOONCAKE_KVCS_SET_WORKERS` | 8 | SDK SET workers per client (non-negative, 0 uses the SDK default) |
| `MOONCAKE_KVCS_SIMPLE_WORKERS` | 1 | SDK |
| `MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` | 30000 | SDK |

The three task limits accept positive decimal uint64 values at startup.
Zero and invalid environment values warn and use the default. On the Master,
positive `--kvcs_max_pending_tasks`, `--kvcs_max_pending_bytes` and
`--kvcs_max_tasks_per_batch` flags override the corresponding variables.
Each process reads its own byte limit. Set client credit high enough for the
largest object. Increasing the Master limits can keep more source memory
pinned during bursts. To restore the old limits, use 4096 tasks and 536870912
bytes on the Master and 536870912 bytes on the client.

Set both GET options before client startup. Expiry of the foreground budget
returns `RPC_TIMEOUT` without counting against the circuit breaker. SDK
timeouts still count. See the [deadline rules](../../../../../docs/source/design/store/kvcs-tiering.md#7-configuration-upgrades-and-acceptance-tests).

The read and write windows overlap SDK calls, each with up to
`MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` keys. A free slot immediately takes the next
sub-batch. Calls within one `BatchGet` or `BatchPut` share a timeout, including
queue time. A single sub-batch and reads with overlapping destinations run
inline. Only keys confirmed missing or with a stored size/header mismatch enter the
write window. Each driver uses separate read and write pools. The SDK worker
counts are independent of both windows. Both counts increased from 1 to 8 so the
SDK can process concurrent batches. This increases thread and shared memory
usage. Set both to 1 to restore the previous worker counts.

Use `PUT /api/v1/kvcs/circuit_breaker?mode=force_open` on the active Master
to isolate KVCS. Use `mode=auto` for probe-based recovery or `mode=off` to
disable the breaker. The override is process-local. Keep startup settings
consistent across HA members. Isolation hides DFS replicas and pauses physical
deletion. Memory stays available. Synchronous DFS writes fail during isolation.

## HA

Upgrade all Masters and clients together before enabling the backend. OpLog
batches containing a replica image and a KVCS operation require room for at
least two entries. A standby restores pending writes, deletes and absolute
DFS pin deadlines. Worker assignments, heat and probe counters are transient.
An ambiguous write timeout leaves a cleanup record for investigation because
a late write can still recreate the object.
