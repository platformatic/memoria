# Valkey storage design

`ValkeyStorage` is an optional Storage for a Memoria `Server`, as defined by the [common design](DESIGN.md). It shares one cache among Servers running in different processes and hosts. Only the Server talks to Valkey; Clients keep talking to their Server and are unaware of it.

```ts
const server = new Server({
  storage: new ValkeyStorage({ prefix: 'responses' })
})
```

## Constraints

The design assumes a server that the application cannot configure or extend. It uses only ordinary data commands and publish/subscribe.

| Feature | Used | Reason |
| --- | --- | --- |
| Strings, hashes, sorted sets | Yes | Available everywhere |
| Pipelines | Yes | Fewer round trips; no transactional meaning |
| Publish/subscribe | Yes | Available everywhere |
| Lua scripts and Functions | No | Not triggers, add operational constraints, and would move policy out of the Server |
| Modules | No | May not be installable |
| Keyspace notifications | No | Require server configuration and are not always available |
| Client-side tracking | No | Not always available |
| Runtime configuration | No | `CONFIG` may be restricted |

The target is Valkey 7.2 or later and compatible Redis OSS versions, deployed standalone or in cluster mode. The design has not been validated against a real deployment yet.

For simplicity, the whole namespace of a cache lives in one hash slot: the prefix is used as a hash tag in every key name. Multi-key commands therefore work in cluster mode, and a cache resides on a single shard. Applications that need to spread load across a cluster use several caches with different prefixes.

## Driver

The Valkey client is `iovalkey`, declared as an optional peer dependency. `ValkeyStorage` lives in its own entry point and loads the client with `await import()` during `initialize()`. Applications that use only the in-memory cache never install or load it. A missing client fails initialization with `MEMORIA_MISSING_DEPENDENCY`.

Publish/subscribe requires a dedicated connection, so each `ValkeyStorage` owns one connection for commands and one for subscriptions. Connections belong to the instance that created them and are released when it closes.

## Role of memory

Valkey is the source of truth. The Server's memory is a local copy of entries it has read or written, bounded by `maxEntries`, which is local to the process.

- `get()` is served from the local copy and falls back to Valkey.
- Enumeration always queries Valkey.
- Writes and deletions are applied to Valkey and then to the local copy.
- When the local copy is full, writes still reach Valkey; the entry is simply not retained locally.

## Keys

Every key and the event channel live under the cache prefix, without exception. Two caches with different prefixes on the same Valkey are fully independent: each has its own entries, indexes, expirations, leader, and events.

Every key name, and the event channel name, has the form:

```
{<prefix>}:v<V>:<rest>
```

- `{<prefix>}` is the hash tag. Valkey hashes only the text between the braces, so every key of a cache maps to the same slot. The prefix must not contain `}`, which would end the hash tag early.
- `v<V>` is the storage schema version. It is implicit in every key, so an incompatible change of layout uses a new version and never reads or corrupts keys written by an older one. Two versions under the same prefix behave as independent caches.
- `<rest>` is one of the names in the table below.

For example, the value of entry `a` in cache `responses` with schema version 1 is stored at `{responses}:v1:entry:a:value`.

Identifiers and tags are arbitrary strings. They are encoded unambiguously when used in key names, so caller data cannot be confused with separators.

| Key, after `{<prefix>}:v<V>:` | Type | Content | Native TTL |
| --- | --- | --- | --- |
| `entry:<id>:value` | String | Serialized value | Until `expiresAt` |
| `entry:<id>:metadata` | Hash | Entry metadata | None |
| `entry:<id>:children` | Sorted set by `updatedAt` | Identifiers of direct children | None |
| `tag:<tag>` | Sorted set by `updatedAt` | Identifiers of entries with that tag | None |
| `entries` | Sorted set by `updatedAt` | Identifiers of all entries | None |
| `expirations` | Sorted set by `expiresAt` | Identifiers of entries that expire | None |
| `leader` | String | Identity of the Server that owns expiration processing | Lease duration |
| `tmp:<server>:<unique>` | Sorted set | Intermediate result of a tag query | Five minutes |

The metadata hash has flat fields. The two list-valued fields are JSON-encoded, since identifiers and tags can contain any separator:

| Field | Content |
| --- | --- |
| `id` | Entry identifier |
| `parentIds` | JSON-encoded list |
| `tags` | JSON-encoded list |
| `createdAt`, `updatedAt` | Unix milliseconds |
| `staleAt`, `expiresAt` | Unix milliseconds; absent for persistent entries |

Notes:

- Metadata and value are separate keys so that enumeration and traversal never load values, and so that single metadata fields can be read or updated without rewriting the rest.
- Tags and parents are read from the metadata hash. No per-entry reverse index is needed.
- Only the value has a native TTL. It exists solely to release memory; nothing depends on it firing.
- Metadata has no native TTL, so the information needed to clean up an entry is still present when its expiration is processed.
- Persistent entries have no TTL on their value and are absent from `expirations`.
- `entry:<id>:children` can exist before its parent entry and remains after a non-recursive deletion of that parent while children still reference it.
- Indexes are sorted sets because enumeration is ordered by `updatedAt` and paginated by position, which plain sets do not support.

Values are serialized with the V8 serialization format, which supports the same types as structured cloning. The serializer can be replaced through an option.

## Reads, writes, and enumeration

**Reads.** A local miss loads the metadata hash and the value together and applies the common freshness rules. If the metadata exists but the value does not, the value has been lost, typically through eviction under memory pressure: the read returns a miss and the Server removes the entry through the protected deletion flow, including its cascade.

**Writes.** Replacement reads the previous metadata, preserves `createdAt`, and runs the protected deletion flow before writing. The write stores the value with its native TTL, the metadata hash, and the memberships in `entries`, in each tag index, in each parent's children index, and in `expirations` when the entry expires. The Server then publishes `upsert`. These steps are pipelined but not atomic; a partial failure leaves metadata and references that later cleanup can use.

**Enumeration.** `list()` reads `entries`, and `children()` reads the parent's children index, both by position in ascending `updatedAt`. Batches carry an offset and a limit, as in the common contract.

`listByTags()` computes unions and intersections of the tag indexes in Valkey, which is possible because all keys of a cache share one hash slot. A filter can combine both operations, and the combined result must be paginated by position, so the query uses temporary sorted sets:

1. Each nested group is intersected into a temporary key.
2. The temporary keys and the remaining single tag indexes are united into a final temporary key, keeping `updatedAt` as the score.
3. The requested batch is read from the final key by position.
4. The temporary keys are deleted.

Temporary key names include the identity of the Server and a unique value, so queries from different Servers, and concurrent queries from the same Server, never affect each other. Each temporary key is created with a TTL of five minutes by default. The TTL is only a safety net: it removes the keys left behind by a Server that crashes before deleting them. A filter made of a single tag reads its index directly and needs no temporary key.

Enumeration checks metadata before including a result. An identifier found in an index without metadata is an orphan and is removed from that index when encountered.

## Deletion

The cascade runs in the Server, one level at a time, through the protected deletion flow. It is invoked for every descendant, so deletion policy is identical with and without a Storage. Traversal reads `entry:<id>:children` even when the parent entry is absent, includes already expired dependents, and shares one visited-identifier set.

Removing one entry reads its metadata, removes its identifier from each tag index, from each parent's children index, and from `entries`, and deletes its value and metadata. Its own children index is kept while children still reference it. The Server then publishes `delete`, or `expire` for the source of an expiration.

Cleanup preserves recoverability: metadata and the `expirations` reference are removed last, after the dependent work they identify has completed. A cascade interrupted by a failure or a crash is retried from the surviving references.

## Expiration

Valkey does not run code when a key expires, and this design does not rely on notifications. Expiration is driven by the `expirations` index and processed by one Server at a time, the leader.

The leader follows the common expiration design, applied to shared data:

1. It keeps a single timer armed on the earliest score in `expirations`.
2. When the timer fires, it reads a bounded batch of due identifiers.
3. For each one, it rechecks the metadata, since the entry may have been renewed.
4. It invokes the protected deletion flow with reason `expire`.
5. It removes the reference from `expirations` only after the cascade has completed.
6. It rearms the timer on the next expiration.

Every `upsert` message published by a Server carries the entry's `expiresAt`, so the leader can rearm its timer for an earlier expiration without rereading the index. Since messages can be lost, the leader also rereads the head of `expirations` when it acquires leadership and at a slow safety interval.

The timer is subject to the event loop delay and resolution described in the common design. Reads enforce expiration immediately in every Server, whether or not the leader has processed it.

## Leader lease

Leadership is a lease held in the `leader` key. Servers do not communicate with each other to elect a leader; Valkey arbitrates.

1. Each Server tries to create `leader` with its own identity, only if the key does not exist, with a TTL equal to the lease duration. This is a single `SET` with `NX` and `PX`.
2. The Server whose command succeeds is the leader. It records when its lease ends on its own clock.
3. The other Servers are refused and retry at a fraction of the lease duration, with random jitter.
4. The lease is not renewed. When it ends, the leader stops processing expirations and competes again like every other Server; it may win again.
5. If the leader stops or crashes, the key expires by itself and another Server takes over.

The leader holds no state: its only task is the timer on `expirations`, which a new leader rebuilds by reading the index. A change of leader therefore costs nothing.

Consequences, all within the best-effort contract:

- Two Servers can briefly both believe they are the leader. An expiration is then processed twice; removal is idempotent, but its events can be duplicated.
- A short interval without a leader can occur between the end of a lease and its reacquisition. Expirations wait, and reads still enforce them.
- The cost is one command per Server per retry interval.

A leader that closes does not delete the `leader` key; it stops processing and lets the lease expire. Deleting the key without checking its content could remove the lease of a Server that has just taken over.

A stable leader could later be obtained by extending the lease with `WATCH` and a transaction, without changing the rest of the design.

## Events and local copies

Events travel on a single publish/subscribe channel under the cache prefix.

- Every Server publishes the events of its own mutations: `upsert` and `delete`.
- Only the leader publishes the events of expirations: `expire` for the source and `delete` for its descendants.
- A message carries the event type, the entry identifier, the `source` of the mutation, the identity of the publishing Server, and, for `upsert`, the entry's `expiresAt`.

A Server receiving a message from another Server drops its local copy of that entry, since the message does not carry the value, and delivers the event to its subscribed Clients. It ignores its own messages, never starts a cascade in response, and never republishes.

During initialization, the Server subscribes to the channel before its local copy becomes usable, so no entry is cached locally while its changes could go unnoticed.

Delivery is at most once. When the subscription connection is interrupted, the Server clears its entire local copy before using it again, because it cannot know which messages it missed.

Two situations are not detected, because nothing publishes a message for them:

- Valkey evicts a key under memory pressure. A local copy stays valid until its own expiration; the Storage notices the loss on the next read that reaches Valkey.
- A program other than Memoria writes to the cache keys.

## Options

| Option | Meaning |
| --- | --- |
| `prefix` | Cache prefix and hash tag for every key and the event channel; required, and must not contain `}` |
| `temporaryKeyTtl` | Safety TTL of the temporary keys used by tag queries; five minutes by default |
| Connection settings | Passed to the Valkey client |
| `leaseDuration` | Duration of the leader lease |
| `leaseRetryInterval` | Interval between attempts to acquire the lease; a fraction of the lease by default |
| `expirationCheckInterval` | Slow safety interval at which the leader rereads the head of `expirations` |
| `serializer` | Replacement for the default value serializer |

## Failures

A failed Valkey command rejects the affected operation with `MEMORIA_STORAGE_ERROR`, retaining the underlying error as its cause. Missing entries and expired reads remain normal results.

Multi-step operations are not transactional. Their ordering keeps enough state to retry: references are removed after the work they identify, and orphaned index members are removed when enumeration encounters them.

Clocks are local to each Server. Differences between hosts shift freshness and expiration accordingly.

## Application to undici-cache-redis version 2

[undici-cache-redis](https://github.com/platformatic/undici-cache-redis) currently provides an Undici response-cache store and a cache manager, including response variants, tag invalidation, and local tracking. Version 2 will be built on Memoria: a `Server` subclass holding the response policy, configured with `ValkeyStorage`, and a `Client` subclass exposing the Undici store and management interfaces.

Response-specific behavior stays in the specialization:

- It derives stable entry identifiers from the request identity and the response variant, including the request header values selected by `Vary`.
- It stores response status, headers, body, and matching information in the entry value. Protocol freshness decisions are translated into the common freshness timestamps without moving response policy into Memoria.
- It maps response cache tags to entry tags. Tags remain selectors in the generic cache; any policy that invalidates related tagged responses is implemented through protected overrides in the Server subclass.
- It represents explicit response dependencies through parent identifiers where needed. A grouping parent can identify variants of one request, allowing deletion through normal dependency traversal.
- Operations that would need several round trips from a Client, such as finding the variant matching a request, are custom message types handled in the Server.
- It adapts the streaming write interface to publish an entry only after the response has been accepted and its body completed within configured limits. Aborted or oversized writes must not expose a partial response as a valid entry.
- It implements management operations using entry, tag, and child enumeration, and uses common subscriptions for change events. Management deletion and automatic expiration enter the same protected deletion policy.

Expiration preserves the expired response's tags and relationships long enough for specialization-specific dependent deletion, because metadata has no native TTL and is removed only after the cascade. Local coherence no longer depends on client-side tracking.

The version 2 adapter must preserve Undici's response matching, revalidation, and stream behavior at its boundary. The generic cache does not decide whether a response is cacheable or how a conditional request is performed.

The indexed layout is a new storage schema. Version 2 must use a separate prefix from an incompatible existing deployment unless an explicit migration is provided. Exact public adapter signatures and migration tooling belong to the undici-cache-redis version 2 implementation; this document specifies how its behavior maps to Memoria rather than claiming those interfaces already exist.
