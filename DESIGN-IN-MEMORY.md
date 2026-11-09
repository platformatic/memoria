# In-memory backend design

This document proposes two in-process backends for the [common cache contract](DESIGN.md) across Node.js worker threads:

1. **JavaScript with worker-local storage and a shared ownership directory.** This is the existing design: workers retain values and indexes in their own heaps, locate possible holders through a shared directory, and exchange requests and invalidations.
2. **Rust/WebAssembly with shared storage.** This is the newly measured approach: all workers access the same values and indexes in shared WebAssembly memory, partitioned into sixteen independently locked arenas.

The primary selection criterion is operational simplicity: avoiding worker-to-worker cache requests, replica synchronization, and distributed index queries. The Rust/Wasm approach is the preferred direction for that goal. Its storage path requires no message transport or external service. Measurements support its viability and lower CPU cost; higher application throughput is not a requirement for choosing it.

| Concern | JavaScript ownership directory | Rust/Wasm shared storage |
| --- | --- | --- |
| Values and indexes | Worker-local, potentially replicated | One shared store |
| Remote reads | Ownership hint, then direct worker request | Direct access through the local Wasm instance |
| Mutations | Local changes plus invalidation messages | Shared changes under partition locks |
| Listings and dependency discovery | Query members and merge results | Query shared indexes |
| Coordination during cache operations | Ports, request tracking, notifications, membership | Sixteen internal locks, asynchronous waits |
| Main-thread responsibilities | Membership and startup configuration | Shared-memory initialization and worker supervision |
| Implementation burden | Distributed routing and replica lifecycle in JavaScript | Allocation and synchronization inside the Rust engine |
| Runtime dependencies | Node.js worker APIs | Node.js plus a packaged Wasm module; no Redis server |
| Validation | Ownership-directory prototype and earlier reports | Shared-store prototype, hierarchy checks, and full application comparison |

Both approaches retain the common public API, symbol-based extension model, expiration rules, multiple-parent relationships, and best-effort enumeration and mutation semantics. The sections below describe the intended designs and distinguish them from the guarantees established by each prototype.

The **peer baseline** used in the latest benchmarks is the original implementation with a main-thread metadata directory, replicated worker directories, `BroadcastChannel` notifications, and `postMessageToThread()` value requests. It is a predecessor of the ownership-directory design below. Results against that baseline must not be presented as a direct comparison against the complete ownership-directory proposal.

## Approach 1: JavaScript ownership directory

### Architecture

- Each worker owns its Cache instance, local values, metadata, parent and tag indexes, expiration work, and protected implementations.
- One `SharedArrayBuffer` contains the ownership directory and is shared by all participating workers.
- The main thread maintains the current member list. It does not maintain key metadata, execute cache operations, or forward ordinary value requests.
- Workers establish direct `MessagePort` connections on demand and reuse them for subsequent requests.
- `BroadcastChannel` carries invalidations and distributed index queries. It does not broadcast cached payloads.

Each logical cache has an explicit identity, its own directory, and isolated channels. All participants use the same configuration and value serialization policy. A worker is one member of a given logical cache, with a lifetime-specific source identity for notifications and requests.

### Ownership directory

The directory contains 2^24 unsigned 32-bit slots, occupying 64 mebibytes allocated once for the process. Zero means no ownership hint; a positive value identifies a participating worker thread. Actual resident memory depends on which pages have been touched.

A deterministic hash function maps the complete entry identifier to an integer. The lower 24 bits select a slot. Every worker uses the same function and parameters. Hash results are cached per worker using least-recently-used eviction with a configurable entry capacity. This cache contains hash results, not entry values.

The directory deliberately accepts collisions, overwrites, and obsolete hints. Aligned typed-array loads and stores are used without locks or atomic operations. There are no fingerprints, payload pointers, or multi-field records in a slot. The directory does not establish value publication ordering or consistency.

A slot names one possible holder, not every holder. Another key can overwrite it. A worker can retain a valid copy while the slot points at a worker that no longer has the entry. Remote requests always include the original identifier; the recipient looks up that exact identifier, and the requester verifies the returned identifier.

### Read and publication paths

1. Check the local value and enforce freshness and expiration.
2. On an eligible local hit, compute or retrieve the identifier's hash. If its slot names another worker or is empty, publish the current worker identifier. Return the local entry.
3. On a local miss, read the directory slot. An empty slot, a departed member, or a hint pointing back to the current worker produces a miss.
4. Otherwise, request the exact entry through a direct connection to the indicated worker.
5. Verify the returned identifier, freshness, and invalidations observed while the request was pending. Reject an obsolete response.
6. Store an accepted entry and its local indexes without modifying the ownership directory. A successful remote lookup has already found a valid holder; acquiring a replica does not republish ownership or restore the previously observed hint if the slot has changed meanwhile.

Successful explicit writes publish ownership. Local reads also refresh ownership, including subsequent reads of an acquired replica, but avoid rewriting a slot that already names the current worker. A local read can therefore repair a hint pointing at a departed or invalidated owner. Multiple live copies can repeatedly replace each other's hints; this is an accepted cost of this policy.

A missing remote entry is a cache miss. There is no broadcast search or fallback owner discovery. Connection failure and timeout are observable failures with stable error codes. Mutations are not automatically replayed when their outcome is unknown.

Deletion does not clear the directory slot: another colliding key may already have replaced its contents. Refreshing ownership does not guarantee that all stale hints will be repaired; repair requires a local hit or a successful explicit write.

### Direct connections and membership

Initialization attaches message listeners before joining membership. The main thread distributes membership changes and supplies the shared directory through startup configuration. New members begin with empty local values; no global key snapshot is transferred.

Membership is needed to determine which workers must respond to distributed listings, child discovery, and recursive deletion work. The shared directory names only one possible holder per slot; it cannot enumerate all participants or all copies. Broadcasting a query alone does not reveal when all participants have responded. The member list establishes the expected responders so that an operation can distinguish completion from a missing response or participant failure. It does not provide a transactional snapshot across membership changes.

A value lookup could attempt a direct connection using only the thread identifier from the directory and handle connection failure or timeout. Membership is retained primarily for completion tracking of distributed operations, while also allowing reads to reject known departed owners without attempting a connection. The main thread maintains this list without coordinating individual cache operations.

For the first request to another worker, the requester creates a `MessageChannel`, retains one port, and transfers the second with `postMessageToThread()`. This bootstrap follows the on-demand connection pattern used by undici-thread-interceptor. Runtime internals can route the bootstrap through the main thread; later messages use the direct port.

Concurrent connection attempts must share completion where possible. Simultaneous connections in opposite directions must remain valid until their pending requests complete. Each request has a correlation identifier, an expected peer, and a configurable timeout. Late responses cannot complete an unrelated request.

Departure closes affected connections and rejects pending requests. Hints to departed workers remain harmless because membership is checked before use. Closing one worker releases its own resources without shutting down the logical cache for other workers. Restarted workers receive new lifetime identities.

### Mutations and notifications

Writes and deletions follow the common protected operations. A replacement preserves creation time and completes its identified dependent deletion before publishing the replacement. First writes do not cascade.

The mutation path applies local changes and sends invalidations to other members. Receivers remove affected local copies and notify their local listeners. They do not treat a notification as a new public deletion, rebroadcast it, or independently start another cascade. The origin handles its own event locally.

Pending remote reads retain relevant invalidations until completion so that a reply cannot blindly restore an entry invalidated during the request. Internal mutation ordering must distinguish obsolete responses from newer accepted entries; freshness timestamps alone do not provide a total order across writers.

Delivery is asynchronous and best-effort. Ordinary notification delivery is not an acknowledgment that every replica has processed a mutation. A known interruption clears local copies. Silent message loss cannot be repaired by the notification channel alone.

### Distributed indexes and dependency traversal

The ownership directory replaces key routing only. It does not encode parent relationships, tags, expiration, or the set of all entries.

Workers index their resident entries by every declared parent and tag. Relationships to absent parents remain queryable. Removing a parent without recursion retains the child references needed for later traversal.

Listings query participating workers for bounded batches of local results. The requester merges and deduplicates identifiers, applies the common offset and batch options, and fetches complete entries when requested. Cancellation and closure release remote iteration state. These operations have the common best-effort enumeration semantics.

Recursive deletion must discover children across all participating workers at every traversal step, not only at the worker named by an ownership hint. The initiating mutation owns the traversal and its visited-identifier set. Explicit internal requests execute the required protected deletion work at participants and return completion; passive change notifications do not own traversal.

Traversal must preserve multiple-parent semantics, tolerate cycles, visit children of absent parents, and await the dependents it identifies. Partial failures retain enough pending work and relationships to retry. Membership changes do not create a transactional snapshot; participant failures must not be reported as a successfully completed cascade.

### Expiration and lifecycle

Workers enforce expiration on reads and retain metadata needed for later cleanup. Background processing uses bounded batches, rechecks current metadata, and enters the protected expiration deletion path. Duplicate cleanup across replicas must be idempotent. Entering the stale window does not delete descendants.

Initialization and closure follow the shared lifecycle contract. Shutdown stops new requests, settles active work where possible, releases pending queries and iterators, leaves membership, and closes owned channels and ports. Idle handles must not unnecessarily keep the process alive.

### Validation status

The measured JavaScript prototype exercises the ownership directory, local-hit refresh, lazy connections, invalidations, and shallow dependency graphs. It does not yet implement the complete expiration, arbitrary-depth distributed traversal, compound tag filtering, and lifecycle contract described above. These remain implementation requirements, not guarantees established by the benchmarks.

The experiments showed a nearly idle main thread and lower tail latency in mixed isolated workloads, with lower throughput than the directory-replicating baseline. Refreshing local hits reduced avoidable application misses at an additional hashing and shared-memory cost. Application measurements included cold population and have limited repetitions.

Measurements are retained in [the directory report](bench/SAB-DIRECTORY-RESULTS.md) and [the local-hit refresh report](bench/SAB-REFRESH-RESULTS.md). Hash implementation details in those experimental reports do not constrain this design.

## Approach 2: Rust/Wasm shared storage

### Architecture and integration

Each logical cache owns one shared `WebAssembly.Memory`, backed by a `SharedArrayBuffer`. Startup configuration supplies that memory and the compiled module to participating workers. Each worker instantiates the module against the same memory and receives an exclusive worker slot for its native stack and command/result scratch space. Configuration and serialization must agree across participants.

The shared store contains values, metadata, parent and tag indexes, and expiration indexes. Workers retain their Cache instances and execute JavaScript policy and protected overrides locally. They do not retain authoritative entry replicas or ownership directories. Returned values are decoded into caller-owned JavaScript objects; modifying them does not mutate storage.

Ordinary reads, writes, listings, and dependency traversal call the local Wasm instance directly. There are no owner lookups, remote value requests, per-peer ports, broadcast invalidations for replica coherence, or distributed result merging. The main thread supplies startup resources and supervises workers; it does not execute individual cache commands. Startup resource sharing and worker lifecycle coordination still exist.

The engine is an embedded Redis-inspired data structure implementation, not a Redis client or server. Deployments package the compiled Wasm module with the JavaScript adapter. Building that artifact requires Rust; running it requires no external Redis/Valkey process or network connection. The measured hierarchy uses JSON serialization over binary String storage; a production value serialization policy remains part of backend configuration.

### Sixteen partitions and sixteen locks

The complete storage key hash selects one of **sixteen partitions**. Each partition has exactly one mutex protecting its dictionaries, ordered structures, allocator, and deferred reclamation. There are no additional allocator locks. Reads also acquire the partition lock before copying results into worker-exclusive scratch.

A bounded spin precedes asynchronous `Atomics.waitAsync()` retry. The adapter consumes result scratch before yielding and preserves command inputs when an operation must wait. No user callback or protected JavaScript override executes while a native lock is held. A heavily accessed key remains serialized within one partition; partitioning permits commands on different partitions to proceed concurrently.

Individual storage commands are serialized. Ordinary mutation pipelines release locks between commands and resume at the first unexecuted command after contention. The measured hierarchy uses these pipelines, so replacement and recursive deletion remain multi-command, best-effort operations.

The engine also supports bounded isolated mutation batches. They acquire all affected partition locks in ascending order and release acquired locks before waiting if acquisition fails. Isolation does not provide rollback: a runtime error may leave earlier commands applied. This primitive does not make an entire JavaScript traversal transactional.

### Storage structures and memory

The native interface provides binary Strings and Sorted Sets. Key and member dictionaries grow through incremental rehashing. Small Sorted Sets use packed ordered buffers; larger sets use a member hash dictionary and a skip list with spans and backward links for score/rank ranges and reverse traversal. Promotion preserves the previous logical contents on allocation failure.

Each partition uses a buddy allocator with splitting and coalescing under its existing mutex. Deleted keys become unreachable immediately; reclamation of large retired structures proceeds in bounded work units. Memory belongs to a partition and cannot be borrowed by another partition. Capacity errors can therefore occur despite free memory elsewhere or pending reclamation.

The measured configuration reserves **76 MiB** of shared memory: sixteen 4-MiB arenas (64 MiB total), plus control, stack, and scratch space. The one-lock benchmark control uses one 64-MiB arena with the same total reservation. These are prototype configurations, not required capacity defaults for the public Cache API. Shared reservation, live allocated blocks, and process RSS are distinct measurements.

The prototype has explicit input/output limits, fixed worker-slot capacity, and no automatic memory growth or eviction. Exact ABI limits, compact-encoding thresholds, command semantics, and reproduction instructions are documented in [the mini Redis implementation](bench/wasm-cache/MINI-REDIS.md).

### Hierarchy, expiration, and extension points

The JavaScript Cache policy maps entries and metadata to Strings and uses Sorted Sets for membership, parent, tag, and expiration indexes. All workers query the same indexes, so traversal needs no member fan-out or response tracking. Listings still use bounded batches and retain the common best-effort pagination semantics.

Public operations and policy helpers retain the symbol-based override model. The initiating worker owns each traversal and its visited-identifier set, invokes protected deletion for identified descendants, and awaits that work before publishing a replacement. Traversal must handle multiple parents, cycles, and absent parent values. Tags remain selectors rather than automatic dependencies.

Reads reject final expiration immediately. Metadata and pending cleanup work must remain recoverable until the protected expiration deletion and its identified cascade finish. Entering the stale window alone does not cascade. Background cleanup queries shared expiration indexes in bounded batches and rechecks metadata; duplicate cleanup attempts must be idempotent.

Shared indexes remove replica synchronization, but command-level locks do not enforce a total order across an entire graph mutation. Concurrent writes and deletions retain the common best-effort semantics. The measured prototype also permits in-flight database loads to republish after deletion; it neither coalesces nor cancels those loads.

### Notifications and lifecycle

Storage visibility requires no notification: a subsequent command reads the shared store directly. The common `subscribe()` change-event API is a separate requirement. Cross-worker subscriber delivery is not established by the measured storage prototype. Its transport must be specified before claiming full contract coverage; a shared event mechanism could preserve the message-free storage design, but is not implemented or selected here. Cascades and expiration must complete independently of listeners.

Initialization creates shared state once before workers attach. Worker slots must remain exclusive while operations or suspended retries can use them. Closure must stop new operations, settle active work where possible, stop local cleanup scheduling, and release the worker's resources without invalidating storage still used by other participants. Complete initialization, closure, slot reuse, and shared-instance replacement remain integration requirements.

Lock words record ownership. If a worker exits while holding a lock, the supervisor poisons the entire memory instance and wakes waiters. Native traps that strand a lock also poison the instance. Further operations fail with a stable error code; a surviving worker never steals the lock. The prototype detects this condition but does not automatically recreate the cache or reconnect participants. Graceful shutdown and recovery are distinct from this failure detector.

### Validation and decision

Both one- and sixteen-partition configurations passed differential checks against Redis 7.2.4, including 5,000 sorted-member mutations and 10,000 dictionary keys per configuration, plus memory-pressure and reuse checks. Both passed the shared hierarchy suite and 16,000 concurrent iterations each. These checks validate the exercised behavior, not complete conformance to every extension and lifecycle requirement in the common contract.

The application comparison ran 48 trials of 60 seconds with eight frontend workers, four backends, and three repetitions per scenario. It recorded zero request and cleaner errors. Relative to the peer baseline, the sixteen-partition engine used approximately **41–48% less CPU per response in mutation scenarios**. Fixed-rate main-thread CPU fell from about 9% to 0.05%. The other measured Rust engines already achieved comparable CPU savings.

Sixteen partitions reduced recorded waits relative to one partition and improved isolated graph-churn throughput by approximately 92%. Application throughput showed no convincing improvement; the expiration scenario had lower throughput and higher latency. No consistent process-memory saving was established. Full results and variability are retained in [the mini Redis report](bench/REDIS-CACHE-RESULTS.md); earlier treap results are in [the optimized Rust report](bench/OPTIMIZED-CACHE-RESULTS.md).

The reason to prefer this approach is its shared-storage integration: cache access and index traversal no longer require a worker messaging protocol. Allocation and synchronization complexity are encapsulated in the engine. The measurements make that tradeoff viable without requiring an application speedup. Subscriber delivery, full lifecycle integration, failure recovery, and recoverable partial graph cleanup remain work before production use.

## Other experiments

Earlier experiments evaluated centralized map storage, shared SQLite storage, shared immutable payloads, replicated metadata directories, and centralized storage combined with local caching. Those comparisons informed the JavaScript ownership-directory proposal. Broadcast discovery avoided a central directory but added substantial messaging overhead. Larger ownership tables did not show a clear benefit on the measured keysets.

Earlier Rust engines, including the optimized treap implementation, informed the partitioned shared-store proposal and remain benchmark comparators. The one-partition mini Redis configuration is a serialized experimental control. This document proposes the two approaches above; the other experimental transports and storage layouts are not additional backend designs.
