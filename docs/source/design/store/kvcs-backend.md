# KVCS Backend Design

## Overview

The KVCS (KVCacheStore) backend extends Mooncake Store's distributed storage
path with a shared KV cache pool served by an external EFC (data-plane proxy)
process. It uses the `DFS` replica model: the master records a
`DistributedFSDescriptor` and clients read and write through the KVCS
low-level C ABI SDK, targeting a node-local EFC Unix-domain socket.

Unlike the OSS and S3 object-storage adapters, KVCS is a KV cache service
with its own capacity, eviction, and durability semantics. Mooncake delegates
capacity reporting to the KVCS mountpoint stat API and does not maintain a
second capacity model.

## Design Goals

- Reuse `FileStorage` offload coordination and the DFS replica model.
- Access KVCS through the low-level C ABI SDK (`kvcs_ll_*` functions) with
  node-local EFC sockets.
- Report capacity through the KVCS `kvcs_ll_mp_stat` API, integrated with
  Mooncake's DFS usage snapshot and eviction watermarks.
- Keep Mooncake as the sole metadata authority: the provider key is derived
  from the logical key, and KVCS-internal placement is neither tracked nor
  replicated by Mooncake.

## Architecture

The adapter is selected by setting `MOONCAKE_DFS_FS_ADAPTER=kvcs-lowlevel`.
The real client creates a `FileStorage` with a `DistributedStorageBackend`
whose object-storage adapter is `KvcsObjectStorageAdapter`. The adapter owns
a `KvcsLowLevelDriver` (created through `kvcs_ll_create`) bound to the EFC
socket and target mountpoint.

```mermaid
flowchart LR
    M[Master] <-->|"DFS metadata and offload tasks"| RC[Real client]
    RC --> FS[FileStorage]
    FS --> DSB[DistributedStorageBackend]
    DSB --> KVA[KvcsObjectStorageAdapter]
    KVA --> DRV[KvcsLowLevelDriver]
    DRV -->|"kvcs_ll_batch_put / kvcs_ll_batch_get_into"| EFC[EFC process]
    EFC --> KV[KVCS store]
```

## Write Path

When KVCS is active and `MOONCAKE_KVCS_SYNC_WRITE` is true (the default),
`Client::AttachHostId` forces `dfs_replica_num` to 1 for every put. The
client then writes through `WriteDfsReplicas`, which calls the adapter's
`BatchWrite`. The write is synchronous within the put request path.

Set `MOONCAKE_KVCS_SYNC_WRITE=false` to stop forcing the DFS replica. Puts
then follow the caller's `ReplicateConfig`, whose `dfs_replica_num` defaults
to zero, so puts only write to DRAM and data reaches KVCS through the
offload pipeline when the evictor triggers. This lowers put latency but
leaves a durability window. A caller that explicitly requests DFS replicas
still writes them synchronously.

## Offload Path

The offload pipeline (DRAM eviction to KVCS) requires the client to mount
a local disk segment with the master and run the offload heartbeat thread.
In `FileStorage::Init`, KVCS must not take the DFS-mode early return that
skips these steps, otherwise the master's offload queue cannot enqueue
tasks for this client and DRAM eviction drops data without a disk replica.
Other DFS backends keep the write-through early return.

## Capacity and Eviction

The master calls `kvcs_ll_mp_stat` through its own KVCS capacity provider
to read `used_bytes` and `total_bytes` for the configured target. The values
feed the existing `DfsUsageSnapshot`, so DFS watermark eviction covers KVCS
without a second eviction policy. A missing or duplicate target, an SDK
error, or invalid values make capacity unknown until the next refresh.

## Key Encoding

The adapter maps each logical key to one printable provider key using
`mc1:` followed by the hex encoding of the logical key. The encoding is
injective and avoids NUL ambiguity. The encoded key must fit within
`MOONCAKE_KVCS_MAX_KEY_SIZE`.

## Sizing `MOONCAKE_KVCS_MAX_VALUE_SIZE`

The default 4 MiB fits Qwen 7B/8B-class GQA models. Compute the per-block
value size for your model:

```
value_size = layers x kv_heads x 2 x head_dim x 2 x block_size
```

If this exceeds `MOONCAKE_KVCS_MAX_VALUE_SIZE`, the adapter rejects the
value: a synchronous put fails, and an offload attempt drops the data. The
value must be set per deployment to match the model.

The value also sizes IOV shared memory reserved at startup:
`(get_workers + set_workers + simple_workers) x max_keys_per_batch x
max_value_size`. The driver logs this estimate. See the adapter README for
operational notes.

## Limitations

- One configured target per adapter instance.
- One KVCS value per Mooncake object.
- Values must be nonempty and no larger than
  `MOONCAKE_KVCS_MAX_VALUE_SIZE`.
- `RemoveByRegex` and `RemoveAll` return `NOT_SUPPORTED` because the
  low-level interface does not provide the required listing and conditional
  bulk-delete contract.
- Upsert is not atomic: the adapter boundary performs a delete followed by
  an insert-only put.

## Configuration

| Environment variable | Default |
| --- | --- |
| `MOONCAKE_KVCS_EFC_CONFIG` | unset |
| `MOONCAKE_KVCS_EFC_SOCKET` | `/var/run/kvcs/efc-grpc.sock` |
| `MOONCAKE_KVCS_MAX_VALUE_SIZE` | 4 MiB |
| `MOONCAKE_KVCS_MAX_KEY_SIZE` | 1024 bytes |
| `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` | 8 |
| `MOONCAKE_KVCS_GET_WORKERS` | 32 |
| `MOONCAKE_KVCS_SET_WORKERS` | 4 |
| `MOONCAKE_KVCS_SIMPLE_WORKERS` | 8 |
| `MOONCAKE_KVCS_READ_WINDOW` | 8 |
| `MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` | 30000 ms |
| `MOONCAKE_KVCS_SYNC_WRITE` | true |

See the [adapter README](https://github.com/kvcache-ai/Mooncake/blob/main/mooncake-store/src/storage/distributed/kvcs/README.md)
for detailed semantics and operational notes.
