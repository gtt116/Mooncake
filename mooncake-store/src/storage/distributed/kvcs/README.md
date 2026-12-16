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
and recreation. The adapter queries `mc1:<hex(logical_key)>` and writes only
confirmed misses. A concurrent create is queried again. A delete already
sent before recreation may cause a cache miss. A confirmed miss removes the
observed replica, preserving any memory copies. Storage errors alone do not
invalidate a committed replica.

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
| `MOONCAKE_KVCS_PROMOTION_THRESHOLD` | `2` | Master, zero disables promotion |
| `MOONCAKE_KVCS_PROMOTION_WINDOW_SEC` | `60` | Master |
| `MOONCAKE_KVCS_CIRCUIT_BREAKER` | `off` | Master, also accepts `auto` and `force_open` |
| `MOONCAKE_KVCS_EFC_SOCKET` | `/var/run/kvcs/efc-grpc.sock` | SDK |
| `MOONCAKE_KVCS_MAX_VALUE_SIZE` | 4 MiB | SDK |
| `MOONCAKE_KVCS_MAX_KEY_SIZE` | 256 bytes | SDK, after encoding |
| `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` | 8 | SDK |
| `MOONCAKE_KVCS_GET_WORKERS` | 1 | SDK |
| `MOONCAKE_KVCS_SET_WORKERS` | 1 | SDK |
| `MOONCAKE_KVCS_SIMPLE_WORKERS` | 1 | SDK |
| `MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` | 30000 | SDK |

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
