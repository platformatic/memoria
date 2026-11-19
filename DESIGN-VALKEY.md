# Valkey storage design

`ValkeyStorage` is an optional Storage for a Memoria `Server`, as defined by the [common design](DESIGN.md). It shares one cache among Servers running in different processes and hosts. Only the Server talks to Valkey; Clients keep talking to their Server and are unaware of it.

```ts
const server = new Server({
  storage: new ValkeyStorage({ prefix: 'responses' })
})
```

## Requirements

The design assumes a server that the application cannot configure or extend. It relies on hash field expiration, which lets every piece of cache state expire by itself, so no process has to watch for expirations.

- **Valkey 9.0 or later, or Redis 8.0 or later.** These are the first versions providing `HSETEX`, which writes hash fields and their expiration in one command.
- **Standalone or cluster mode.**

| Feature | Used | Reason |
| --- | --- | --- |
| Hashes with field expiration | Yes | Entries and indexes that clean themselves up |
| Pipelines | Yes | Fewer round trips; no transactional meaning |
| Publish/subscribe | Yes | Change events between Servers |
| Client-side tracking | When supported | Extra invalidation of local copies |
| Lua scripts and Functions | No | Not triggers, add operational constraints, and would move policy out of the Server |
| Modules | No | May not be installable |
| Keyspace notifications | No | Require server configuration and are not always available |
| Runtime configuration | No | `CONFIG` may be restricted |

The design has not been validated against a real deployment yet.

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

Every key and the event channel live under the cache prefix, without exception. Two caches with different prefixes on the same Valkey are fully independent.

Every key name, and the event channel name, has the form:

```
<prefix>:v<V>:<rest>
```

- `<prefix>` is the cache prefix. It must not contain `{` or `}`, which would interfere with the hash tags described below.
- `v<V>` is the storage schema version. It is implicit in every key, so an incompatible change of layout uses a new version and never reads or corrupts keys written by an older one. Two versions under the same prefix behave as independent caches.
- `<rest>` is one of the names in the table below.

| Key, after `<prefix>:v<V>:` | Type | Content | Expiration |
| --- | --- | --- | --- |
| `entry:{<id>}` | Hash | Metadata and value of the entry | The whole key, at the entry's `expiresAt` |
| `entry:{<id>}:children` | Hash | One field per direct child | Each field, at that child's `expiresAt` |
| `tag:<tag>` | Hash | One field per entry with that tag | Each field, at that entry's `expiresAt` |
| `entries` | Hash | One field per entry | Each field, at that entry's `expiresAt` |

For example, entry `a` in cache `responses` with schema version 1 is stored at `responses:v1:entry:{a}`.

The entry hash has flat fields. The two list-valued fields are JSON-encoded, since identifiers and tags can contain any separator:

| Field | Content |
| --- | --- |
| `id` | Entry identifier |
| `parentIds` | JSON-encoded list |
| `tags` | JSON-encoded list |
| `createdAt`, `updatedAt` | Unix milliseconds |
| `staleAt`, `expiresAt` | Unix milliseconds; absent for persistent entries |
| `value` | Serialized value |

In the three index hashes, the field name is an entry identifier and the field value is that entry's `updatedAt`, which the Server uses to order enumeration.

Notes:

- Metadata and value share one key, so they are written together, expire together, and are evicted together. They can never disagree.
- Tags and parents are read from the entry hash. No per-entry reverse index is needed.
- Children are kept in their own key so that listing them never transfers the parent's value, and so that the index can exist before its parent: children can declare a parent that has not been written yet, or that never will be.
- Index fields are written with `HSETEX`, which sets the field and its expiration in one command. Rewriting a field replaces its expiration.
- Persistent entries have no expiration on their key or on their index fields. They are removed only by explicit deletion.
- Hashes are used for indexes, rather than sets or sorted sets, because only hash fields can expire individually.
- Identifiers and tags are arbitrary strings. They are encoded unambiguously when used in key names, so caller data cannot be confused with separators or break a hash tag.

Values are serialized with the V8 serialization format, which supports the same types as structured cloning. The serializer can be replaced through an option.

## Cluster

In cluster mode, Valkey places a key according to the text between the first `{` and `}` of its name, the hash tag.

- **The hash tag is the entry identifier.** The two keys of an entry, `entry:{<id>}` and `entry:{<id>}:children`, are stored together, while different entries spread across the cluster and balance storage.
- **Indexes are placed independently.** Each `tag:<tag>` and the `entries` hash is a single key in its own slot. A heavily used tag is one large key on one node, and every write of the cache touches `entries`. If that becomes a bottleneck, `entries` can later be split into several keys without changing the rest of the design.
- **Every command addresses a single key.** No operation requires keys of different entries to share a slot.
- **A write touches several nodes**: the entry, the hash of each of its tags, the children hash of each of its parents, and `entries`. These steps are not atomic.
- **Events use classic publish/subscribe**, which forwards each message to every node. Sharded publish/subscribe is a possible later optimization.

## Expiration

Valkey expires everything by itself. No Server watches for expirations: there is no expiration index, no leader, and no timer on shared data.

This works because of the expiration bound of the common design: an entry never expires after its existing parents, so when a parent's key expires its descendants are gone already or go at the same instant. Nothing has to cascade.

Consequences:

- **Expiration is not observed.** No `expire` event is emitted and the protected deletion flow is never invoked with reason `expire`.
- **Reads enforce expiration** from the entry's own `expiresAt` in every Server, independently of when Valkey physically removes the key.
- **Index fields expire with their entry**, so indexes clean themselves up without anyone knowing which tags an expired entry had.
- **No deletion by tag on expiration.** Tags do not propagate expiration, and no policy can run when an entry expires.

### Applying the bound

When an entry is written, the Server reads `expiresAt` from each of its parents and uses the earliest among those and the requested one. That value becomes the expiration of the entry key and of the entry's fields in every index.

When a parent is written for the first time and children already declare it, the Server walks `entry:{<id>}:children` and lowers the expiration of each child: its entry key, its `expiresAt` field, and its fields in the indexes. It then continues with that child's own children, recursively. Expirations are only ever lowered, so concurrent updates cannot raise one.

This walk is the only downward traversal performed by a write. Replacing an existing parent deletes its descendants instead.

## Reads, writes, and enumeration

**Reads.** A local miss loads the entry hash and applies the common freshness rules. Metadata alone is read by requesting every field except `value`.

**Writes.** Replacement reads the previous metadata, preserves `createdAt`, and runs the protected deletion flow, which removes the previous entry and its descendants. The Server then computes the bounded expiration, writes the entry hash with its expiration, and writes the entry's field in `entries`, in each tag hash, and in each parent's children hash. Finally it publishes `upsert`. These steps are pipelined but not atomic.

**Enumeration.** A hash has no order and cannot be read by position, so the Server reads the whole index and orders it by `updatedAt` itself, then applies the offset and limit of the requested batch.

- `list()` reads `entries`.
- `children()` reads the parent's children hash.
- `listByTags()` reads each tag hash involved and computes unions and intersections in the Server.

Every batch of an iterator repeats this work, which is acceptable for a debugging-oriented operation.

Enumeration checks that an entry still exists before including it. A field found in an index without its entry is an orphan, left by eviction or by an interrupted deletion, and is removed when encountered. The `expired` option has no effect, because Valkey has already removed expired entries.

## Deletion

The cascade runs in the Server, one level at a time, through the protected deletion flow. It is invoked for every descendant, so deletion policy is identical with and without a Storage. Traversal reads `entry:{<id>}:children` even when the parent entry is absent and shares one visited-identifier set.

Removing one entry, after its descendants:

1. Read `parentIds` and `tags` from the entry hash.
2. Remove the entry's field from each tag hash, from each parent's children hash, and from `entries`.
3. Delete the entry's two keys.
4. Publish `delete`.

The entry keys are deleted last, so an interrupted deletion leaves the information needed to finish it. Index fields left behind by a crash expire with their original expiration or are removed as orphans.

## Events and local copies

Keeping local copies coherent is a separate layer with one job: telling the Server that an entry it holds locally is no longer valid. It has two implementations.

| | Publish/subscribe | Native client-side tracking |
| --- | --- | --- |
| Who signals | The Server that writes | Valkey itself |
| Writes and deletions by Memoria | Yes | Yes |
| Expiration and eviction | No | Yes |
| Writes by other programs | No | Yes |
| Availability | Everywhere | Not everywhere |

**Publish/subscribe is always active.** It also carries the typed events needed by `subscribe()`, which tracking cannot provide: tracking only says that a key changed, not whether it was an `upsert` or a `delete`.

- Events travel on a single channel under the cache prefix.
- Every Server publishes the events of its own mutations: `upsert` and `delete`.
- A message carries the event type, the entry identifier, the `source` of the mutation, and the identity of the publishing Server.
- A Server receiving a message from another Server drops its local copy of that entry, since the message does not carry the value, and delivers the event to its subscribed Clients. It ignores its own messages, never starts a cascade in response, and never republishes.

**Native tracking is added when available.** During `initialize()` the Server tries to enable it; if Valkey refuses, the Server uses publish/subscribe alone. The `tracking` option forces either behavior.

- Tracking uses broadcasting mode on the entry key prefix: Valkey signals every changed entry key of the cache, without remembering which keys each Server has read.
- A tracking signal drops the local copy of that entry. It produces no event for Clients.
- **Requirement:** when tracking is supported, it must be supported and enabled on every node of the cluster. The Server does not handle a cluster where only some nodes support it.

The publish/subscribe implementation comes first; native tracking is a second implementation of the same layer.

During initialization, the Server subscribes before its local copy becomes usable, so no entry is cached locally while its changes could go unnoticed. Delivery is at most once: when the subscription connection is interrupted, the Server clears its entire local copy before using it again.

Without native tracking, two situations are not detected, because nothing publishes a message for them:

- Valkey evicts a key under memory pressure. A local copy stays valid until its own expiration.
- A program other than Memoria writes to the cache keys.

Expiration needs no signal in either case: the Server knows the `expiresAt` of every entry it holds locally.

## Options

| Option | Meaning |
| --- | --- |
| `prefix` | Cache prefix for every key and the event channel; required, and must not contain `{` or `}` |
| Connection settings | Passed to the Valkey client |
| `tracking` | `auto` by default; `native` or `pubsub` to force one implementation |
| `serializer` | Replacement for the default value serializer |

## Failures

A failed Valkey command rejects the affected operation with `MEMORIA_STORAGE_ERROR`, retaining the underlying error as its cause. Missing entries and expired reads remain normal results.

Multi-step operations are not transactional. Whatever an interrupted operation leaves behind either expires by itself or is removed as an orphan when enumeration encounters it. The exception is a persistent entry, whose leftovers have no expiration and are removed only as orphans.

Clocks are local to each Server. Differences between hosts shift freshness and expiration accordingly.

## Application to undici-cache-redis version 2

[undici-cache-redis](https://github.com/platformatic/undici-cache-redis) currently provides an Undici response-cache store and a cache manager, including response variants, tag invalidation, and local tracking. Version 2 will be built on Memoria: a `Server` subclass holding the response policy, configured with `ValkeyStorage`, and a `Client` subclass exposing the Undici store and management interfaces.

Response-specific behavior stays in the specialization:

- It derives stable entry identifiers from the request identity and the response variant, including the request header values selected by `Vary`.
- It stores response status, headers, body, and matching information in the entry value. Protocol freshness decisions are translated into the common freshness timestamps without moving response policy into Memoria.
- It maps response cache tags to entry tags. Tags remain selectors in the generic cache. Invalidation by tag, on update, on deletion, or on explicit request, is implemented in the Server subclass by listing the entries of a tag and deleting them.
- It represents explicit response dependencies through parent identifiers where needed. A grouping parent can identify variants of one request, allowing deletion through normal dependency traversal. Such a parent does not need to be written.
- Operations that would need several round trips from a Client, such as finding the variant matching a request, are custom message types handled in the Server.
- It adapts the streaming write interface to publish an entry only after the response has been accepted and its body completed within configured limits. Aborted or oversized writes must not expose a partial response as a valid entry.
- It implements management operations using entry, tag, and child enumeration, and uses common subscriptions for change events.

Version 1 invalidated the dependents of a response in three situations: when the response was updated, when it was deleted, and when it expired. Version 2 preserves the first two and drops the third.

- **Update and deletion.** The response has changed or has been removed, so what was derived from it is no longer valid. This behavior is preserved, through the protected deletion flow of the Server subclass.
- **Expiration.** Invalidating dependents here was wrong. An expired response has not changed; it has only reached the end of its own lifetime, which says nothing about the validity of what depends on it.

In practice, the expiration rule was covering for an application error: a derived entry had been given a longer expiration than the components that had generated it, and the rule removed it when one of them expired. Version 2 addresses the cause instead. Such an entry is declared as a child of its components, and the expiration bound guarantees that it never outlives them.

The version 2 adapter must preserve Undici's response matching, revalidation, and stream behavior at its boundary. The generic cache does not decide whether a response is cacheable or how a conditional request is performed.

The indexed layout is a new storage schema. Version 2 must use a separate prefix from an incompatible existing deployment unless an explicit migration is provided. Exact public adapter signatures and migration tooling belong to the undici-cache-redis version 2 implementation; this document specifies how its behavior maps to Memoria rather than claiming those interfaces already exist.
