---
orphan: true
---

# KVCS tiering for Mooncake Store v0.3.14

Design draft based on [v0.3.14 (e1ea5d31)](https://github.com/kvcache-ai/Mooncake/tree/e1ea5d31bb5e46ff2df9f90e7c2fbaf52fcdee8c/mooncake-store). See also [KvcsManager at 6585fea](https://github.com/kvcache-ai/Mooncake/blob/6585fea6847aa555baf3c3f0bc313b0e20a8b86c/mooncake-store/include/storage/kvcs_manager.h#L26-L49).

**By default, Mooncake commits the memory replica first and offloads it to KVCS asynchronously.** Callers can request a synchronous write. Each tier evicts replicas independently. Promoting a hot object to memory preserves its KVCS replica. During a KVCS outage, Mooncake can isolate the tier and reuse its committed replicas when service resumes.

## 1. Replicas and responsibilities

Mooncake uses the `kvcs-lowlevel` adapter with the `disk` backend, a single tenant, and a single storage target. The design assumes that all clients see the same objects and that a query hit means the complete object is readable.

**M** denotes a memory replica (`MEMORY`). **K** denotes a committed KVCS replica. Each key has at most one logical K, represented by `ReplicaType::DFS`.

**K has no client owner.** `ObjectMetadata.client_id` identifies the writer. The client ID in a task identifies its executor. K survives [client departure](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L2641-L2653). Even after all clients restart, any client connected to the same KVCS can read K using the descriptor committed by the master.

| Component | Responsibilities |
| --- | --- |
| `MasterService` | Manages `ObjectMetadata`, object locks, replica allocation and commit, and the operation log (OpLog). |
| `KvcsManager` | Monitors capacity and maintains the KVCS index, pending operations, task queues, and circuit breaker state. Calls back into the master for validation and commit. |
| `KvcsWorker` | Runs on KVCS-enabled clients only. A dedicated thread batches offloads, promotions, cleanup, and probes through `DistributedStorageBackend` and the SDK. |

This path runs when `UsesKvcs()` is true. It reuses the DFS read path, bypasses local SSD offload scheduling, and operates independently of `enable_offload`. Regular DFS, `LocalSsdManager`, `ClientTaskManager`, and their thread pools retain their existing behavior.

## 2. Write policy

Single and batched `Put` and `Upsert` calls follow the same policy. The client no longer [forces a DFS replica request](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/client_service.cpp#L582-L590). With the default `dfs_replica_num=0`, the foreground write can complete without K. The master decides whether to offload when it first commits M. Setting `dfs_replica_num=1` or enabling synchronous writes requires one K before the call succeeds.

| Mode | Commit sequence | What success guarantees |
| --- | --- | --- |
| Asynchronous (default) | At the first `PutEnd`, the master selects a valid M, increments its `refcnt`, and records a `WRITE`. The client holding M writes K in the background. On success, the master publishes K and releases the reference. | M is committed. Losing the only source before offload finishes can lose the cache entry. |
| Synchronous, explicit DFS replica, or DFS-only | Record a `WRITE` before the foreground write to KVCS. Commit all required replicas together once every write succeeds. | K is committed. A failure returns an error without falling back to a memory-only write. |

Only an M with a pending `WRITE` needs offload. Repeated commits, copies, promotions, and eviction of K do not trigger another offload. A repeated `Put` is idempotent. If M already exists without K, a synchronous request waits for the matching allocation's task or reports that K is not ready. This prevents [reporting an existing key as a successful synchronous write](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/client_service.cpp#L2106-L2111).

### Immutable KV cache entries and the mc1 key format

**Within a storage namespace, a key always identifies the same content.** This applies across `Upsert`, recreation after deletion, and retries after failover. Callers must use a new key for different content. KVCS queries, writes, reads, and deletes keep the [`mc1:<hex(logical_key)>`](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/include/storage/distributed/kvcs/kvcs_driver.h#L25-L40) format and existing DFS descriptors. Writes can reuse K. A conflicting length or checksum for the same key causes the write to fail. Regular DFS behavior is unchanged.

**An in-flight delete can cause a cache miss after recreation.** A new write can reuse K before an older `DELETE` completes. If a read confirms that K is missing, Mooncake keeps M when available. If K was the only replica, the caller receives a miss and can recompute the entry. Callers must handle a `Get` miss even after `Exists` succeeds. Registering a new write to KVCS cancels older deletes that have yet to start and stops retries of old deletes.

### Query before writing

`KvcsDriver::BatchQuery` dynamically resolves and prefers `kvcs_ll_batch_size`
to validate the stored payload size against the expected object size, falling
back to `kvcs_ll_batch_query` when the SDK symbol is absent (`0.6.0`) or the
active EFC/backend reports `-ENOSYS` / `-ENOTSUP`. Synchronous and asynchronous
writes share [KvcsObjectStorageAdapter::PutBatch](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_object_storage_adapter.cpp#L152-L175). Both paths omit the pre-write `BatchDelete`.

| Query result on the target | Action for each entry |
| --- | --- |
| Exact size match (`ok`) | Reuse the object. Skip `BatchPut` entirely if every key hits. |
| Confirmed `not_found` | Send missing entries to `BatchPut` and return results in the original order. |
| Stored size mismatch or corrupt header (`DFS_PARTIAL_WRITE`) | Forward to conditional `BatchPut` so EFC can evict truncated chunks (`-EAGAIN` → `REPLICA_IS_NOT_READY`, excluded from circuit-breaker failures) or reject complete size conflicts (`-EEXIST` → post-put recheck returns `INVALID_PARAMS` with `may_have_written=false`). |
| Parameter error, timeout, service unavailable, or unexpected result count | Leave affected entries unwritten and unpublished. Retry or fail according to the error. |
| `EEXIST` from a concurrent write after the query | Query again and apply the same reuse rules, rejecting persistent size mismatches with `INVALID_PARAMS`. |

When falling back to legacy `kvcs_ll_batch_query`, a result of `total_size=0`
means the backend omitted the length; legacy queries cannot verify length on
disk chunks that omit `total_size`.

## 3. Independent eviction and promotion

`KvcsManager` maintains an LRU index for published K replicas, including objects with only K. Each entry tracks the logical key, replica ID, last hit time, and hit count within the current window. Publishing or removing K updates this index. The [DRAM index](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/include/metadata/lease_eviction_index.h#L60-L65) and `KeySlot` layout stay unchanged.

`KvcsManager` periodically calls `kvcs_ll_mp_stat()` and selects the single row where `index == mountpoint_index`. The default `index=0` gives the pool-wide aggregate. The manager computes utilization as `used_bytes / total_bytes` from that row alone. If the buffer is too small, it resizes it using `count_out` and retries. Capacity is unknown if the call fails, the selected row is absent or duplicated, total capacity is zero, or usage exceeds capacity.

| Trigger | Transition | Rules |
| --- | --- | --- |
| DRAM eviction | M + K → K, or M → object removed | Use the existing memory reclamation path. Skip replicas referenced by offload tasks. |
| KVCS exceeds its high watermark | M + K → M, or K → object removed | Evict the least recently used replicas first until usage reaches the low watermark. Account for space already scheduled for release. Pause eviction while capacity is unknown. |
| Successful reads of K reach the threshold (two in 60 seconds by default) | K → M + K | Allocate a temporary M if no usable M exists, no promotion is in progress, and memory watermarks and quotas permit it. The target client reads the entire object from K and verifies it before publishing M. |

Before eviction, recheck the replica ID, read leases, object-level hard and soft pins, references, and grouping rules under the object lock. Protect K throughout promotion. If promotion fails, reclaim only the temporary M. Only successful foreground reads of K count toward promotion. `Exists` calls, replica lookups, transfers, and probes do not count.

Only a confirmed miss for an individual object can [remove metadata for K](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/client_service.cpp#L5293-L5310). The master's `view_version` and replica ID must match those observed at read time. This cleanup issues no physical delete. [KVCS_NAMESPACE_NOT_FOUND](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_capi_driver.cpp#L77-L86) indicates a service error.

### DFS soft pins for important keys

The [object-level soft pin in v0.3.14](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L165-L188) affects both memory and [KVCS eviction](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L449-L455). Its semantics stay the same. Writers can use `ReplicateConfig.dfs_soft_pin_ttl_ms` to protect K alone.

- Protection is off by default. A positive TTL travels with `WRITE` and starts when the master first publishes K. `KvcsManager` stores the expiration time in the LRU entry. Reads, repeated `Put` calls, and promotions leave the deadline unchanged. Once the pin expires, K returns to normal eviction priority.
- KVCS first evicts unprotected replicas in LRU order. If it still needs space, `allow_evict_soft_pinned_objects` determines whether it can evict protected replicas. M remains independently evictable. A promoted M does not inherit the DFS soft pin.
- The pin affects watermark eviction only. Writers that require confirmation of offload can also request a synchronous write. Explicit `Remove` calls, older deletes already in flight, or backend data loss can still remove K.

## 4. Tasks and concurrency

The `ExchangeKvcsTasks` batch RPC lets workers report completions, hits, failures, and the number of bytes they can accept. The master returns tasks and circuit breaker state. Workers poll even when idle. With the breaker enabled, a worker suspends KVCS data access when its state expires or its node enters backoff. Control messages and probes continue.

- Allow at most one active task per key in each direction. At scheduling and commit, validate the master's `view_version`, breaker generation, task ID, executor, and source and target replica IDs. Foreground `Start` calls return an allocation ID. Single and batched `End` and `Revoke` calls return this ID for each entry so late callbacks cannot modify a newer allocation.
- Bound the number of tasks, bytes in flight, and time spent holding source memory. If an executor exits, retry with a valid source from the same allocation. When the queue fills or retries run out, retain M, record the degraded write, and clean up uncommitted data.
- Register and validate tasks under the object lock. Release the lock before I/O or waiting for the log. A timeout revokes permission to commit. Reuse buffers only after outstanding access has finished or been fenced off.

## 5. KVCS circuit breaker

The master controls KVCS read routing and task scheduling. **Opening the breaker preserves committed K replicas** without scanning or rewriting them. Clients check local breaker state before calling the SDK so cached descriptors cannot bypass isolation. The control channel stays active.

| State | Behavior and transitions |
| --- | --- |
| `CLOSED` | Track failures per EFC node. A node backs off after at least 20 calls in 10 seconds with a failure rate of 50% or higher. Open the global breaker when a majority of active nodes are unhealthy. A single-node deployment uses that node's result. Supplement low traffic with probes. |
| `OPEN` | Suspend KVCS data I/O. Enter `HALF_OPEN` after a 10-second cooldown. When the breaker is forced open, probes only report status. |
| `HALF_OPEN` | Rotate through nodes. On the same `mountpoint_index` as normal traffic, write a dedicated probe key, read and verify it, then delete it. Each probe has a one-second timeout. Close after three consecutive successful rounds. A failure restarts the cooldown. |

Count SDK timeouts, connection failures, and unavailable services or mountpoints. Exclude ordinary misses, invalid arguments, insufficient capacity, per-key busy/eviction responses (`-EAGAIN` / `REPLICA_IS_NOT_READY`), size/header mismatch probes (`DFS_PARTIAL_WRITE`), and reads abandoned when the foreground budget expires. If a probe write fails solely because the disk is full, verify reads and cleanup first. Retry the write after space becomes available.

| Operation while isolated | Behavior |
| --- | --- |
| `Get`, `Exists`, and batch queries | Serve M when available. A key with only K appears as a miss. Internally, record that the breaker skipped the read and keep K. |
| Asynchronous write | Commit only M for new writes. For an existing key with only K, keep K and report success once M commits. |
| Synchronous or DFS-only write | Fail immediately with `DFS_SERVICE_UNAVAILABLE`. |
| Background work | Continue DRAM eviction. Pause KVCS eviction and promotion, cancel unfinished background offloads, and release references safely. |
| `Remove` | Commit the logical removal and `DELETE` first. Defer physical deletion and execute only valid deletes after recovery. |

On recovery, resume reads, process pending deletes, and refresh capacity. Then resume offload and promotion at a limited rate. Recovery skips a full scan to backfill memory replicas written during isolation.

## 6. Master HA and OpLog

`PUT_END` records all committed replicas after a change. Removing the last replica emits `REMOVE`. The pending operations table stores the current `WRITE` or `DELETE`, operation ID, and associated replica IDs by logical key. The operation ID distinguishes requests across generations and stays out of the KVCS key.

For a DFS soft pin, `WRITE` records the requested TTL. Once K is published, `PUT_END` and snapshots store the absolute expiration time. Failover preserves the remaining lifetime. Removing K clears the pin. The existing [object-level soft pin](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/docs/source/design/store/mooncake-store.md#L435-L449) remains runtime-only.

[OrderedOpLogWriter::CommitBatch](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/include/ha/oplog/ordered_oplog_writer.h#L90-L108) commits object and pending operation changes atomically. Updates to the same key take effect in order.

| Event | Object state | Pending operation |
| --- | --- | --- |
| Asynchronous write accepted for offload | M | Record `WRITE`, replacing any older `DELETE`. |
| Synchronous write starts | Keep the previous committed state. | Record `WRITE`, replacing any older `DELETE`. |
| Offload or synchronous write succeeds | Publish K and the other completed replicas. | Clear the matching `WRITE`. |
| Write abandoned or last source M confirmed lost | Leave K unpublished and retain any surviving replicas. | If a physical object may exist without a valid K, replace `WRITE` with `DELETE`. Otherwise clear `WRITE`. |
| Eviction of M from M + K, or successful promotion | K or M + K, respectively | None. |
| Eviction of K or explicit removal | Keep remaining replicas or remove the object. | Record `DELETE` for the removed K and cancel any write in flight. |
| Physical delete completes with no late write possible | Unchanged | Clear the matching `DELETE`. |

### Commit and cleanup

- **Persist `WRITE` before writing. Persist replica removal and `DELETE` before physical deletion.** The client stops [deleting directly by logical key](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/client_service.cpp#L3899-L3905). Only KVCS with OpLog changes [when Put returns](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L5635-L5647). Asynchronous writes wait for M and any accepted `WRITE` to become durable. Synchronous writes wait for a durable commit that includes K. A log failure prevents acknowledgment and early release of resources.
- Lift the [restriction on KVCS eviction with OpLog](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L8005-L8008) only once removal and cleanup can recover after failover. Before each delete dispatch, recheck the operation ID. An existing K or a new `WRITE` blocks retries of older deletes. Once all writes have finished, an already absent object counts as a successful delete.
- A timed-out SDK write can finish after deletion and recreate an orphan. Keep the cleanup record and raise an alert until the old write has finished or the backend has fenced it off. A single query miss cannot settle the operation.

### Failover

The standby replays both the object and pending operations tables. Snapshots capture them together. Log truncation occurs only at complete batch boundaries. Task queues, hit counts, executor assignments, and automatic breaker counters are transient.

1. The new leader restores committed replicas and rebuilds the K index. In automatic mode it probes first. A forced-open breaker stays open.
2. Resume valid asynchronous `WRITE` operations by querying first. On a confirmed miss, wait for M from the same allocation to remount before retrying. Each `WRITE` carries its recovery deadline, which stays fixed across failover.
3. Abandon uncommitted synchronous writes and writes that cannot recover before their deadline. Resume valid `DELETE` operations once connectivity returns. Later hits can retrigger unfinished promotions.

## 7. Configuration, upgrades, and acceptance tests

Capacity monitoring uses the existing DFS settings. The defaults are a 90% high watermark, a 70% low watermark, and a five-second polling interval.

| Setting | Default | Scope and behavior |
| --- | --- | --- |
| `MOONCAKE_KVCS_MOUNTPOINT_INDEX` | `0` | Both masters and all clients use the same `uint32` index for queries, writes, reads, deletes, probes, and capacity statistics. |
| `MOONCAKE_KVCS_SYNC_WRITE` | `false` | The client waits for K to commit when enabled. |
| `MOONCAKE_KVCS_PARALLEL_GET` | `true` | For mixed hits in `batch_get_into_multi_buffers`, the client reads M and K in parallel. Set to `false` to finish reading M before starting K. |
| `MOONCAKE_KVCS_PIPELINE_H2D` | `true` | For K-only hits in `batch_get_into_multi_buffers`, copy each completed sub-batch to the GPU while other reads continue. Requires more than one SDK sub-batch, distinct keys, disjoint device buffers and object checksums disabled. Set to `false` before client startup to wait for all reads before copying. |
| `MOONCAKE_KVCS_GET_TIMEOUT_MS` | `0` | Optional time limit in milliseconds for foreground KVCS batch reads. Zero uses the SDK operation timeout alone. |
| `MOONCAKE_KVCS_MAX_PENDING_TASKS` | `16384` | The master limits the combined number of queued and running offload and promotion tasks. |
| `MOONCAKE_KVCS_MAX_PENDING_BYTES` | `2147483648` (2 GiB) | The master limits the total bytes of those tasks. Each mooncake client independently limits the bytes it accepts per poll. The per-poll limit must accommodate the largest object. |
| `MOONCAKE_KVCS_MAX_TASKS_PER_BATCH` | `32` | Maximum tasks the master returns in one `ExchangeKvcsTasks` response. |
| `MOONCAKE_KVCS_READ_WINDOW` | `8` | Concurrent SDK sub-batches per client batch read. Range 0–256. Both 0 and 1 select serial execution. |
| `MOONCAKE_KVCS_WRITE_WINDOW` | `8` | Concurrent SDK sub-batches per client batch write. Range 0–256. Both 0 and 1 select serial execution. |
| `MOONCAKE_KVCS_GET_WORKERS` | `8` | GET workers per KVCS SDK client. Accepts nonnegative integers. Zero selects the SDK default. |
| `MOONCAKE_KVCS_SET_WORKERS` | `8` | SET workers per KVCS SDK client. Accepts nonnegative integers. Zero selects the SDK default. |
| `MOONCAKE_KVCS_PROMOTION_THRESHOLD` | `2` | The master promotes an object after this many hits within the window. Zero disables promotion. |
| `MOONCAKE_KVCS_PROMOTION_WINDOW_SEC` | `60` | The master's hit-counting window in seconds. |
| `MOONCAKE_KVCS_CIRCUIT_BREAKER` | `off` | `off` disables the breaker, `auto` enables automatic isolation and recovery, and `force_open` isolates KVCS. Both masters use the same setting. The mode can change at runtime. |

The limits on pending tasks, pending bytes, and tasks per batch are read at initialization. The environment variables accept positive decimal `uint64` values. Zero or invalid values trigger a warning and fall back to defaults. Positive master flags `--kvcs_max_pending_tasks`, `--kvcs_max_pending_bytes`, and `--kvcs_max_tasks_per_batch` take precedence over their environment variables. Raising the default queue limits from 4,096 tasks and 512 MiB to 16,384 tasks and 2 GiB reduces skipped offloads during write bursts. A backlog may hold more source memory.

Set the GET options before starting the client. The client checks the read lease for M when it observes the transfer complete, independently of K. A K read requires a valid lookup when it starts. Because the key identifies immutable content, a verified K read can succeed after the lease expires. The master can evict K after expiry, in which case a read can miss.

With pipelined reads, the client records `batch_get_latency_us` after the last GPU copy. On the sequential path, it records this metric before the copies. Compare the duration of the entire `batch_get_into_multi_buffers` call when measuring the effect of pipelining.

The SDK operation timeout (`MOONCAKE_KVCS_OPERATION_TIMEOUT_MS`, 30 seconds by default) bounds K reads. A positive foreground budget can shorten it for `BatchGet`. On timeout, the client stops submitting new sub-batches and waits for outstanding calls to release their buffers. Affected keys return `RPC_TIMEOUT`. The foreground budget does not apply to promotions, probes or writes.

`MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` determines how reads and writes split into sub-batches. As soon as one sub-batch completes, the client submits the next. All sub-batches in a `BatchGet` or `BatchPut` share a deadline that includes queue time. A single sub-batch or overlapping read destinations force serial execution. The write window applies only to objects confirmed missing or with a stored
size/header mismatch from the pre-write query.

Read and write windows use separate thread pools. To let the SDK process concurrent sub-batches, the default GET and SET worker counts each increase from one to eight. This increases thread and shared memory requirements. Set both counts to one to restore the previous worker counts.

Both masters and all clients use the same mountpoint index parser during KVCS initialization. An unset index defaults to 0. An invalid value fails initialization with `INVALID_PARAMS`.

A single `uint32_t` replaces `KvcsEfcTarget`. The change removes [JSON and YAML mountpoint parsing](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_efc_target.cpp#L12-L45) and preserves the EFC socket setting. The [driver](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_capi_driver.cpp#L395-L403) and [capacity query](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_capacity_provider.cpp#L21-L38) both accept 0. Target logs and capacity matching use the index alone. The `mountpoint_id` parameter is removed.

To retain a nonzero index during an upgrade, set it explicitly. Keeping the same target and `mc1` format requires no data migration. Enable tiering only after both masters and all clients support the new protocol and log format. Older clients may delete objects before writing, so mixed deployments are unsafe. Once the new log format has been written, a direct rollback to an older master is unsupported.

| Acceptance scenario | Required result |
| --- | --- |
| Leave the mountpoint index unset, set it to 0, then specify a nonzero value. | The first two cases use only the pool-wide aggregate. The SDK receives the nonzero index unchanged and the manager selects its row. A missing row suspends watermark eviction. |
| Mix existing keys, missing keys, and failed queries in one batch. | Only missing keys are written. The pre-write delete count stays at zero. Timeout retries and concurrent conflicts never publish a replica twice. |
| Delay KVCS, saturate the queue, and restart all clients. | Asynchronous `Put` returns without waiting for KVCS. Synchronous writes never fall back to memory alone. Committed K replicas remain readable. Task references are eventually released. |
| Fill each tier independently, then read a hot K concurrently. | Each tier reclaims space independently. A K-only entry is evictable. Concurrent hits in the same round trigger one promotion, and subsequent reads hit M. |
| Write ordinary keys alongside important keys with only a DFS soft pin. | An important key's M remains evictable while K gets priority for retention. Reads, promotion, and failover leave its expiration time unchanged. Normal priority resumes at expiry. |
| Complete an old delete after recreating a key. | The old task stops retrying and its callback cannot change the new metadata. A confirmed loss of K preserves M or returns a miss without issuing another physical delete. |
| Exercise automatic isolation, forced isolation, and recovery. | A single failed node leaves healthy nodes usable. Global isolation avoids erroneous deletes and prevents idle clients from using cached descriptors to access K. Recovery performs no backfill scan. |
| Fail over at the durability boundaries for writes, publication, and deletion. Inject late callbacks. | Old requests cannot commit or revoke new allocations. Snapshots and the OpLog restore pending cleanup. |
| Disable KVCS or saturate its queue. | Non-KVCS reads and writes, SSD offload, regular DFS, `COPY`, `MOVE`, node departure, and HA regression tests pass. |

Monitor writes skipped after a query hit, actual write volume, pending bytes, maximum queue wait, degraded writes, promotions, evictions, breaker state, probe outcomes, and pending deletes.

## 8. RFC draft: KVCS GET IOV to GPU

This extension targets `gtt116/Mooncake:kvcs/v0.3.14` for Aone 90754571.
It adapts the callback approach and SDK region API from internal Mooncake MR
32375158 to this baseline. It is an opt-in data-path change requiring review
and GPU performance evidence before enabling it in production.

### Configuration and scope

| Environment variable | Default | Accepted values | Effect |
| --- | --- | --- | --- |
| `MOONCAKE_KVCS_IOV_READ` | `false` | `true`, `false`, `1`, `0` | Pass full-object KVCS read destinations directly to the SDK memory-constructor callback for `batch_get_into_multi_buffers`, `batch_get_into`, and full-object `get_into` (both host and GPU buffers), bypassing `client_buffer_allocator_` staging. |
| `MOONCAKE_KVCS_PIN_GET_IOV` | `true` | `true`, `false`, `1`, `0` | On the first GPU scatter read, attempt to register each SDK GET mapping once with `cudaHostRegisterPortable`. Has no effect without IOV reads. |

Set these variables before creating the client and keep them fixed during its
lifetime. Defaults preserve the existing staged read path. Range reads and
other storage adapters keep their existing paths. Python signatures, object
keys, checksums, replica metadata, and the master wire protocol are unchanged.
Duplicate keys use the existing verified-result fan-out path. With IOV reads
disabled, eligible staged reads retain `MOONCAKE_KVCS_PIPELINE_H2D` behavior.
IOV reads notify completion once per successful key after its copies finish;
failed reads do not publish a ready buffer.

With `MOONCAKE_STORE_CHECKSUM=1`, multi-buffer reads use host staging and
verify the checksum before copying to GPU destinations. IOV reads can still
fill the host staging buffer. This preserves the existing staged-read
verification boundary; the final H2D copy is not separately verified.

**C++ ABI change:** `ObjectGetRequest`, `KvcsIoRequest`, `KvcsHostRegistration`,
and the internal
`ObjectStorageAdapter` vtable change. Rebuild native consumers and the Python
wheel together; do not mix old and new C++ libraries in one process. Old and
new client processes can use the same master and KVCS namespace. This section
is the local RFC draft; it does not represent an approved or filed RFC issue.

### Ownership and completion

The SDK owns the region descriptors and mappings until client destruction.
Mooncake only queries `KVCS_WORKER_GET`; SET mappings are not registered.
Registration is attempted once per client, and only successful registrations
are owned by that client. Partial registration failure keeps pageable copies
available for the remaining regions. Mooncake resolves `kvcs_ll_get_iov_regions`
dynamically from the loaded `libkvcs` object providing `kvcs_ll_create` (via
`dladdr` + `dlopen(..., RTLD_NOLOAD)` + `dlsym`, with weak-symbol support when
compiled against newer headers), so wheels built against `libkvcs 0.6.0`
automatically enable GET IOV pinning when deployed with `libkvcs 1.0.5+` at
runtime while safely falling back to unpinned callback copying on older SDKs.
Builds without the SDK retain the unsupported adapter stub.

Registration selects a destination GPU and remembers that device for
unregistration. Registration, copies, waits, and cleanup restore the caller's
CUDA context, including an initially unbound thread. They do not restore a
missing context by selecting device 0. CUDA client targets link the CUDA driver
API; CPU-only builds and the master do not gain this dependency.

Each active batch exclusively borrows a driver-owned copy context. The context
reuses a nonblocking CUDA stream for each destination device. The callback
submits every hit, then waits on all used streams before returning, including
after a partial submission failure. Registering the mapping does **not** extend
the lifetime of a payload: the SDK may reuse its bytes as soon as the callback
returns. A copy or wait failure becomes `TRANSFER_FAIL`, never a cache miss.
Positive callback entries with a wrong length become `FILE_READ_FAIL`.
Completed entries are not copied again on subsequent SDK callbacks. Unfinished
entries use batched `get_into` fallbacks within the original absolute deadline
to distinguish misses from service errors. Each fallback group's total buffer
size is bounded by `MOONCAKE_KVCS_MAX_VALUE_SIZE`, preserving the per-worker
scratch limit. Overlapping destination slices serialize sub-batches.

Host scatter reads also work in CUDA builds when CUDA explicitly reports that
no device is visible. Other pointer-query errors remain read failures. Mixed
transfer/KVCS reads honor `MOONCAKE_KVCS_PARALLEL_GET` with IOV enabled or
disabled: `false` completes the transfers before starting KVCS, using the
original batch deadline rather than granting a fresh timeout.

The caller must stop and join read users before closing the client, as required
by the synchronous client lifetime contract. Teardown drains and destroys copy
streams, unregisters successful registrations, then destroys the SDK client.
A completion error permanently excludes its copy context from reuse. It does
not prevent cleanup once all submitted work is confirmed complete, including
when device restoration fails after a successful wait or a later drain succeeds.
If completion cannot be confirmed or unregistering fails, the driver logs an error and deliberately
retains the affected resources and SDK mappings until process exit. It must not
unmap memory that CUDA could still own. This retention does not extend callback
payload validity or provide recovery from a broken CUDA context; such a client
should not be reused.

Create CUDA and Mooncake clients inside each spawned worker. Do not initialize
CUDA or a live SDK client in a parent and then fork it. The vLLM connector can
continue passing its existing per-layer GPU pointers through the multi-buffer
API; no connector API change is required by this design. Actual vLLM startup,
concurrent workers, and shutdown still require integration validation.

### Validation and performance gate

Build and run `kvcs_scatter_test`, `kvcs_object_storage_adapter_test`, and, when
the SDK is available, `kvcs_capi_scatter_test`. The latter substitutes the SDK
C boundary to test the production driver without EFC. CUDA tests skip when
hardware is unavailable. `VLOG(1)` reports batch keys and registered-source
hits; initialization reports successful region registrations.

With a CUDA wheel, torch, a KVCS-enabled master, and EFC, run:

```bash
MOONCAKE_KVCS_IOV_READ=true MOONCAKE_KVCS_PIN_GET_IOV=true \
  python mooncake-store/tests/e2e/kvcs_iov_gpu.py \
  --host "$CLIENT_HOST" --master "$MASTER_ADDR" --workers 2
```

The script uses independent spawned clients and checks disjoint GPU slices,
guard bytes, repeated reads, partial misses, and duplicate-key fan-out. It
prints per-worker latency measurements after warmup. For measurement use, for
example, `--bytes 1048576 --iterations 100`. Compare the base wheel and changed
wheel on the same machine in alternating order for at least five runs each.
Measure defaults first, then the tuned configuration above; also disable
pinning with `MOONCAKE_KVCS_PIN_GET_IOV=false` to isolate its effect. Record SDK,
CUDA, GPU, worker and batch-window settings, median latency, and min/max spread.
This is an end-to-end read measurement, not isolated H2D bandwidth. No speedup
is claimed without these measurements. Benchmarking against the original base
and a full vLLM run remain acceptance requirements beyond the fake-SDK tests.
