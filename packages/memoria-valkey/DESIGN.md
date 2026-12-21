# Valkey cache design

The cache implements the [core cache contract](../../docs/design.md#public-contracts). Its [README](README.md) documents setup, options, ownership, and errors.

Valkey stores the shared cache. `ValkeyCache implements Cache<T>` applies dependency and expiration rules using backend metadata and indexes. `createMemoryCache<Entry<T>>()` creates its internal read-through cache. There is no storage base class, wrapper, or subclass-hook contract.

The public methods execute operations directly and use explicit `try/finally` blocks to track accepted work. There is no operation dispatcher. Lists accept `offset` and `limit`; iterators request independent pages through these methods. `WorkerServer` can host a `ValkeyCache` through the same `Cache<T>` contract.

## Expiration without a shared cleanup process

Every shared entry and index reference carries its own expiration. Valkey removes it when due. There is no expiration index, elected cleanup owner, or timer for shared data.

The core [expiration bound](../../docs/design.md#the-expiration-bound) makes this possible: a descendant never outlives its existing parents, so a parent's expiration does not require recursive deletion.

- Index fields expire with the entries they reference.
- Reads check stored deadlines, independently of physical cleanup timing.
- The internal cache can clean up its copies without touching authoritative Valkey data.

## Requirements and connections

Valkey 9+ or Redis 8+ supplies `HSETEX`, used to write index fields with their expiration. Both standalone and cluster deployments are supported.

The implementation uses hashes, pipelines, classic publish/subscribe, and optional client-side tracking. It does not require Lua scripts, Functions, modules, keyspace notifications, or runtime configuration changes.

`iovalkey` is a dependency of this package, not the core package. The driver is loaded during the async cache factory's connection setup.

A standalone cache owns a command connection and a subscriber. For a cluster, the driver manages command routing and the cache subscribes on each primary. Subscriber connections reconnect independently, and cluster refreshes reconcile the set of primary subscribers.

## Key layout

All keys are hashes under `<prefix>:v2:`:

| Suffix                   | Content                              | Expiration                             |
| ------------------------ | ------------------------------------ | -------------------------------------- |
| `entry::{<id>}`          | Entry metadata and serialized value. | Whole key at the entry's `expiresAt`.  |
| `entry:children::{<id>}` | One field per direct child.          | Each field at that child's expiration. |
| `tag::<tag>`             | One field per entry with that tag.   | Each field at that entry's expiration. |
| `entries`                | One field per entry.                 | Each field at that entry's expiration. |

An index field's name is the entry ID and its value is `updatedAt`, used for listing order.

For prefix `responses`, ID `user:1`, and tag `profiles`:

```text
responses:v2:entries
responses:v2:entry::{user:1}
responses:v2:entry:children::{user:1}
responses:v2:tag::profiles
```

Every key and the event channel has the versioned prefix. V2 does not read, migrate, or delete V1 keys. A future incompatible layout must use a separate version.

Names are stored literally. Braces are reserved for cluster hash tags, and `::` separates key kinds from their arguments. Different prefixes and layout versions are independent namespaces.

### Entry fields

| Field                    | Content                                                  |
| ------------------------ | -------------------------------------------------------- |
| `id`                     | Entry ID.                                                |
| `parentIds`, `tags`      | JSON arrays.                                             |
| `createdAt`, `updatedAt` | Unix milliseconds.                                       |
| `staleAt`, `expiresAt`   | Unix milliseconds, absent when that deadline is not set. |
| `value`                  | Serialized bytes.                                        |

Metadata and value share one key, so expiration and eviction remove them together. Parent and tag metadata in the entry provides the reverse information needed to remove index references.

A children index can exist without its parent entry, supporting virtual parents. Persistent entries and references have no expiration.

## Cluster routing

The cluster hash tag is the entry ID. An entry and its children index share a slot; unrelated entries can be distributed across the cluster.

Tag indexes and the global `entries` index are independently placed. Each command addresses one key. An operation affecting several indexes therefore routes commands independently rather than grouping cross-slot keys into a transaction.

Every write touches `entries`; a heavily used tag is also a single large key. Splitting these indexes would require a separately designed change. Classic publication is forwarded across cluster nodes; sharded publication is not currently used.

## Operation sequencing

### Reading

The cache first checks its internal memory cache. On a miss, it reads entry hash metadata and requests the value only when needed. Metadata-only traversal does not deserialize values.

A remote entry is cached internally as the value of an independent entry. The internal cache defaults to memory but can be any `Cache<Entry<T>>`. The remote entry's original metadata remains intact; its parent and tag indexes are not recreated internally.

### Writing

1. Read the previous entry, if present, and retain `createdAt`.
2. On replacement, delete the previous entry and its descendants.
3. Read existing parents and compute the expiration bound.
4. Write the new entry and its index references.
5. Publish `create` or `update`.
6. If a formerly virtual parent has acquired a finite deadline, lower descendants that would outlive it.

The entry hash and whole-key TTL commands form a pipeline. Index fields are updated independently with `HSETEX`, using absolute field expiration when finite. These operations run concurrently across their routed connections.

This is not a transaction. A failure can leave the entry and some indexes updated while others are unchanged. Concurrent first writes can both report `create`; the choice between creation and replacement is best-effort.

### Deleting

Traverse backend children indexes, including those of virtual parents. For each existing entry, after its descendants:

1. Read the entry's parent and tag metadata.
2. Remove its references from `entries`, tag hashes, and parent children hashes.
3. Delete its entry and children-index keys.
4. Invalidate the internal copy and publish the deletion event.

The replacement target does not publish `delete`; its later write publishes `update`. A visited set terminates cycles and repeated paths.

Deleting entry keys last retains metadata for cleanup if index removal fails first. Interruption is still possible, and persistent orphaned data does not expire on its own.

### Validity changes

Update the entry's stored expiration and whole-key TTL, and update the expiration of each index field referencing it. A persistent deadline removes those expirations.

Lowering traverses descendants that would otherwise outlive the new bound. Raising is capped by parents and leaves descendants unchanged. Invalidate the internal copy and publish `updateValidity`.

Reading metadata and applying changes are separate commands. A concurrent cache's change can be overwritten.

### Listing

The cache reads the relevant index hashes, combines tag groups where necessary, orders matches by `updatedAt` and ID, and selects a page.

It validates referenced entries before pagination so an orphan does not consume a result slot. Orphans are removed from the indexes that reference them.

Candidates are read in batches of at most 64. Each batch completes its reads before starting orphan cleanup. Cleanup groups missing IDs by index and sends one multi-field `HDEL` per affected key, with independent cluster routing. A read failure does not start cleanup for that batch; a cleanup failure still rejects the listing. Already completed operations are not rolled back.

Recursive child listings order each level independently and track visited IDs. Every iterator page repeats backend reads and ordering; no cursor is stored.

The `expired` option cannot recover entries already removed by Valkey. Listing is not a snapshot of concurrent changes.

## Internal cache invalidation

Two mechanisms update internal copies:

| Change source                     | Classic publication | Native tracking |
| --------------------------------- | ------------------- | --------------- |
| Memoria writes and deletions      | Yes.                | Yes.            |
| Expiration and eviction           | No.                 | Yes.            |
| Other programs writing entry keys | No.                 | Yes.            |

Internal publication carries the change type, entry ID, source, and publishing cache ID. The source is the `ValkeyCache` instance ID, including for operations forwarded by a worker server. The separate sender field identifies self-publications to ignore. Peer messages invalidate internal copies without repeating traversal or publication.

Native tracking broadcasts changes under the exact entry prefix. Its notifications contain keys, not cache semantics: the receiver extracts IDs and discards internal copies.

RESP2 tracking redirects to the subscriber's connection ID. Setup enables `CLIENT TRACKING ON BCAST PREFIX … REDIRECT <id>` before subscribing to `__redis__:invalidate`. Reconnection obtains a new ID and restores subscriptions.

Automatic fallback accepts only recognized ACL denials or unsupported `CLIENT`, `CLIENT ID`, or `CLIENT TRACKING` replies. Unexpected server replies and transport errors propagate. If subscribing to invalidations fails, tracking is disabled before considering fallback; a failure to disable tracking rejects setup with its original cause.

Classic cluster messages can reach every primary, so only one active subscriber processes them. Native notifications remain node-local and are handled on every primary. Mixed native-tracking support across primaries is rejected.

Subscription loss and recovery invalidate all copies belonging to the instance in the internal cache, since classic events may have been missed. Publication is not durable or exactly-once. Without tracking, external writes and eviction can leave an internal copy usable until its own expiration.

Internal cache operations run without a queue. Each remote read or write uses a sequence token so an invalidation can cancel its pending fill. Reads bypass internal copies while writes or invalidations are in progress and discard internal cache results if the sequence changes during a read. Invalidations wait for existing fills before deleting; new fills skip internal storage until invalidation finishes. A superseded fill removes its copy before completing.

Internal cache IDs are namespaced by the Valkey cache instance ID. A full reset lists internal cache IDs and deletes only this instance's copies, without closing or replacing the cache. A full internal cache skips the fill instead of rejecting an already successful backend operation.

## Failure and ownership

The optional value schema is checked before replacement writes have side effects. Remote values are validated after decoding, outside the serializer error boundary; internal cache hits are validated before returning their values. Value-bearing index listings share the remote read path, so iterator pages enforce the same schema. Schema validation reports `MEMORIA_VALIDATION_FAILED` rather than a storage or serialization error. ID-only and metadata-only operations do not validate values.

Cache factories wait for command and subscription readiness. A setup failure closes acquired connections and any owned internal cache before rejecting.

Shutdown rejects new operations, drains accepted work, disconnects backend connections, and waits for pending internal cache invalidations to remove internal copies. It closes the internal cache only when owned. Application close listeners run afterward.

`createValkeyCache` accepts a generic `Cache<Entry<T>>` as its internal cache. Like `createWorkerServer`, it always owns an implicitly created cache and borrows a supplied cache unless `closeCache: true`. Worker hosting is explicitly composed through `createWorkerServer({ cache, name, closeCache })`.

Values use MessagePack through `msgpack5` 7.0.1 or later with `msgpack5({ mapExtension: 0x4d })` by default, matching Watt. `connect()` imports the package lazily unless both custom `serializer` and `deserializer` functions are supplied. Metadata always uses the same MessagePack configuration and loads it lazily when needed, independently of custom value codecs. Plain objects and `Map` instances remain distinct; `Date` and `Buffer` values are supported. Object properties holding `undefined` are omitted, `Set`, `RegExp`, and `Error` instances are not preserved, and `bigint` and top-level `undefined` are unsupported. The key layout is unchanged, but entries written by the previous `msgpackr` or V8 serializers are incompatible. Deployments must use a fresh prefix, even with custom value codecs, because metadata also changes format. There is no automatic codec migration.

Backend command failures retain their underlying cause. Multi-command operations are not rolled back; references either expire or can be removed as orphans during listing. Persistent leftovers may require explicit repair.

The command-capability probe requires `COMMAND INFO HSETEX` to confirm support on every primary before subscriptions are configured. All probe errors, including ACL denials (`NOPERM`), reject setup with their original cause. This check is independent of automatic tracking fallback. Neither check makes a failed multi-command mutation atomic.
