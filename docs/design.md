# Memoria design

Memoria is a dependency-aware cache for Node.js. Entries can name parents and tags. Rewriting or deleting a parent invalidates its descendants, and a child cannot outlive an existing parent.

The [API reference](reference.md) documents the application API. This document explains the semantics and the boundaries between cache, provider, and transport. Backend-specific behavior belongs to the provider package.

## Public contracts

The interfaces in [`packages/memoria/src/types.ts`](../packages/memoria/src/types.ts) are the public contracts:

| Contract         | Responsibility                                                                          |
| ---------------- | --------------------------------------------------------------------------------------- |
| `CacheAPI<T>`    | Application-facing reads, writes, listings, iterators, change listeners, and lifecycle. |
| `ProviderAPI<T>` | Execution of typed cache operations, change listeners, and lifecycle.                   |
| `ServerAPI`      | Identity, lifecycle status, and shutdown of a running server.                           |

`Cache` implements `CacheAPI` and delegates operations to `ProviderAPI`. It contains no worker identifiers, ports, handshake state, remote request timers, or reconnection policy.

`Provider` implements the contract using in-memory entries and indexes. `WorkerProvider` implements the same contract by forwarding operations to a server. They do not inherit from one another. Backend implementations also implement `ProviderAPI` rather than extending the in-memory provider.

The files may group several implementations together. Their contracts, rather than their module locations, define the dependency boundary.

Application code should depend on interfaces and factories. Private methods use JavaScript `#` names and are not subclass hooks. Neither transport internals nor dependency-traversal internals are extension points.

## Ready instances and ownership

| Factory                               | Result                                                    |
| ------------------------------------- | --------------------------------------------------------- |
| `createCache(options?)`               | A ready `CacheAPI`, created synchronously.                |
| `createProvider(options?)`            | A ready in-memory `ProviderAPI`, created synchronously.   |
| `await createWorkerCache(options)`    | A ready `CacheAPI` backed by a connected worker provider. |
| `await createWorkerProvider(options)` | A connected `ProviderAPI`.                                |
| `await createWorkerServer(options?)`  | A running `ServerAPI` in the calling thread.              |

The caller does not perform a second initialization step. Connection-bearing factories wait for readiness and release acquired resources before rejecting if setup fails.

`LifecycleStatus` is `ready`, `closing`, or `closed`. Shutdown changes status to `closing` before rejecting new work. It drains accepted operations, releases owned resources, and finally reports `closed`. Repeated `close()` calls return the same promise.

A provider created internally is always owned. A supplied provider is borrowed unless `ownsProvider: true` transfers shutdown responsibility to the cache or server.

```ts
import { createCache, createProvider, createWorkerServer } from '@platformatic/memoria'

const provider = createProvider({ ttl: 60_000 })
const cache = createCache({ provider })
const server = await createWorkerServer({ provider, name: 'responses' })

// During shutdown, close the users of a borrowed provider before its owner.
await cache.close()
await server.close()
await provider.close()
```

`CacheAPI` and `ProviderAPI` expose `onClose`. The callback receives the shutdown or disconnection error, if any, after closure completes. Asynchronous listener completion is not part of the shutdown barrier.

## Entries, parents, and tags

An entry has an ID, a value, parent IDs, tags, creation and update timestamps, and optional stale and expiration deadlines.

IDs and parent IDs are non-empty, well-formed Unicode strings. Names cannot contain braces or `::`. Tags may be empty; single colons are valid. Invalid names are rejected before a rewrite can invalidate existing data.

Parent IDs and tags are deduplicated. A self-parent is ignored. Several parents and cycles are supported.

```ts
await cache.set('user:1', user, { ttl: 60_000 })
await cache.set('profile:1', profile, {
  parentIds: ['user:1'],
  tags: ['profiles']
})

await cache.delete('user:1') // Also deletes profile:1.
```

Parents are dependencies. Deleting any parent deletes the child, even if other parents remain.

Tags are selectors. They do not create dependencies or propagate expiration. A filter's outer items are alternatives, and an inner array requires every named tag. An empty filter or group matches nothing.

A parent need not exist. An entry can depend on a virtual parent that is never written. Deleting that ID still invalidates its descendants. This makes parents usable as invalidation groups without creating artificial entries.

For a visual reference, see the [dependency diagram](../diagrams/dependencies.png).

## Reads and lifetimes

An entry has up to three phases:

```text
written              staleAt              expiresAt
   |------ fresh ------|------ stale ------|   gone
           ttl                staleTtl
```

The fresh duration and additional stale duration are non-negative safe integer milliseconds. Each falls back independently to the provider default. A zero fresh duration requests a persistent entry, subject to any parent bound.

Fresh reads return the entry. Stale reads require `allowStale: true`. Expired or missing entries return `undefined`, even if an expired entry has not been physically removed.

`createdAt` survives a rewrite. `updatedAt` records the last write and determines listing order. `null` represents an absent deadline.

In-memory values are passed by reference. Entry metadata is copied on reads so callers cannot change the indexes by modifying returned tag or parent arrays. Applications that need consistent local and remote behavior should treat values as immutable: a remote value is copied through structured clone.

### The expiration bound

An entry's expiration is the earliest of its requested expiration and the finite expirations of its existing parents. A persistent parent imposes no bound. A missing parent imposes no bound until it is created.

If a new parent acquires a finite expiration while children already name it, the provider lowers the deadlines of descendants that would outlive it. A descendant already within the bound stops that branch of the traversal.

Only `expiresAt` is bounded. `staleAt` can end up later than `expiresAt`, which is harmless because expiration is checked first. The originally requested lifetime is not remembered, so a bound is not automatically lifted later.

Expiration does not cascade. Under the bound, descendants are already expired or expire at the same moment as their parent. Becoming stale also invalidates nothing.

The bound is not transactional. A child written concurrently with a changing parent can miss the latest bound.

### Validity changes

`updateValidity(id, timestampOrNull)` changes expiration without rewriting the value. It leaves `createdAt`, `updatedAt`, and `staleAt` unchanged.

- Lowering a deadline also lowers descendants that would otherwise outlive the entry.
- Raising a deadline is capped by existing parents and never extends descendants.
- Changing a missing entry does nothing.

Each entry whose deadline changes produces an `updateValidity` event.

## Replacement and deletion

Rewriting an existing entry performs these steps:

1. Read the previous entry and retain its creation timestamp.
2. Delete that entry and every descendant.
3. Bound the replacement's expiration by its parents.
4. Write the new entry and its indexes.
5. Emit `update` for the replacement.

Deleted descendants emit `delete`; the replacement target does not. A first write emits `create`. A full replacement drops parents and tags that were not supplied again.

See the [replacement diagram](../diagrams/replacement.png).

Deletion walks descendants even if the target has no entry of its own. Each walk tracks visited IDs to terminate cycles and avoid repeated visits through shared descendants. This is an implementation invariant, not an overridable traversal hook.

A rewrite is not atomic. Reads can miss between deletion and replacement, and concurrent writes or deletions are not isolated.

## Listing and pagination

`list`, `listByTags`, and `children` return IDs by default and complete entries with `withValues: true`. Stale entries are included. `expired: true` includes physically retained expired in-memory entries.

Results are ordered by `updatedAt`, oldest first. Recursive child listings order each level separately, exclude the starting ID, and visit each descendant once.

The provider receives one listing operation with explicit non-negative safe integer `offset` and `limit`. It returns one page, without retaining an iterator cursor. The cache's iterators convert `batchSize` and `offset` into successive page requests.

An abandoned iterator leaves no provider state to release. Each new page can repeat selection and sorting, so a full iteration may cost more than one array listing. Concurrent writes can lead to skipped or repeated entries.

These are management and inspection operations, not a snapshot API.

## In-memory cleanup and capacity

The in-memory provider keeps entries, parent and tag indexes, and a deadline heap. The deadline map identifies the current record for each ID; stale heap records are discarded or compacted.

A single unreferenced timer targets the next expiration. `expirationResolution` rounds cleanup timing upward so nearby deadlines can share work. A timer removes a bounded batch, then reschedules. Reads still reject expired entries immediately.

Expiration removes each entry independently, with an `expire` event. It does not recursively delete descendants.

`maxEntries` limits the number of real entries. Virtual parents do not count. Before rejecting a new ID with `MEMORIA_FULL`, the provider reclaims expired entries. It does not evict live entries to make room.

## Worker transport

Run the server in whichever thread owns the provider:

```ts
import { createWorkerServer } from '@platformatic/memoria'

const server = await createWorkerServer({ name: 'responses' })
```

Another thread uses:

```ts
import { createWorkerCache } from '@platformatic/memoria'

const cache = await createWorkerCache({ threadId: hostThreadId, name: 'responses' })
```

The topology is a star. Each worker provider has its own channel to the server. Caches do not discover servers, start workers, or communicate with each other. See the [topology diagram](../diagrams/topology.png).

### Connection setup

The worker factory creates a channel, transfers one port with the server name to the explicit host thread, and waits for readiness on the other port. The server accepts matching connection requests and confirms readiness after attaching its handlers.

When supplied with an existing `messagePort`, the factory skips thread routing but still waits for the server's confirmation. The other end must already have been attached by the process's transport setup. There is no public port-attachment or server port-creation hook.

Only the thread-ID path requires `postMessageToThread`. `name` defaults to `'default'`; it is valid only with a thread ID. `connectTimeout` bounds readiness setup, and optional `requestTimeout` bounds an individual reply.

A factory failure closes the connection resources it acquired. A closed remote cache is not automatically reconnected.

### Operations and messages

`ProviderOperation<T>` contains the typed cache operation and its arguments. The provider receives the initiating cache's ID separately as `source`. It must preserve that source when emitting events.

`WorkerProvider` adds correlation IDs and sends operations to the server. The server handles subscription control and otherwise calls `provider.dispatch(operation, source)`. Responses carry their request ID; errors carry their code explicitly because structured clone does not preserve custom error properties.

These message handlers and serialization helpers are private. Their existence does not define a supported subclass or custom-operation protocol.

The worker provider references its port while requests are pending, then unreferences it. Idle caches, including subscribed ones, do not keep their thread alive. The server keeps its hosting thread alive until shutdown.

### Disconnection and shutdown

A lost connection rejects outstanding requests with `MEMORIA_DISCONNECTED`, closes the worker provider, and closes the cache using it. Later cache calls fail with `MEMORIA_CLOSED`.

A request timeout does not roll back remote work. With no timeout, a healthy but nonresponsive peer can leave the request pending.

A server rejects new work while closing, drains accepted operations, closes its ports, and closes an owned provider. Closing a client cache closes its own worker provider, not the server's provider.

## Events

Events describe applied changes, not work that subscribers must repeat. Invalidation and descendant traversal do not depend on listeners being present.

The requesting cache receives its operation's events before its result. Listeners can return promises, but operation completion does not wait for them. Listener throws and rejections are reported as process warnings without interrupting other listeners.

There is no global event order across caches and no exactly-once delivery guarantee across processes.

`source` identifies the initiating cache. Background in-memory cleanup uses the provider's own identity.

## Composition instead of hooks

An application adapter can depend only on `CacheAPI`. A custom provider or decorator implements `ProviderAPI` and can be passed directly to a cache or server.

A provider decorator delegates standard operations through `dispatch`, forwards change and close subscriptions, and makes ownership explicit. An independently implemented provider must preserve dependency traversal, lifetime bounds, listing semantics, and shutdown behavior.

There is no need to override internal read, write, index, expiry, or transport methods. Those are JavaScript-private implementation details.

The current `ProviderOperation` union contains the seven standard operations only. Additional application methods should compose those operations; an optimized custom request would require a separately designed protocol change.

## Backend providers

A backend provider implements the same contract as the in-memory and worker providers. It does not inherit their private state or algorithms.

For cross-process sharing, see the [Valkey package](../packages/memoria-providers-valkey/README.md) and its [backend design](../packages/memoria-providers-valkey/DESIGN.md). Connection settings, serialization, tracking, cluster routing, and key layout are documented there.

## Guarantees and limits

Memoria is a cache, not a database. Applications must be able to rebuild a missing entry.

- Reads reject expired entries, independently of physical cleanup timing.
- A completed deletion has removed the descendants found by that traversal.
- In-memory data does not survive loss of its hosting provider.
- Rewrites and concurrent changes are not isolated transactions.
- Listing is not a consistent snapshot.
- Local values are shared references; remote values are copies.
- Expiration cleanup and event delivery can be delayed.

Application errors have stable codes. Inspect `error.code`; underlying failures are retained as `cause`. See the [error reference](reference.md#errors).

## Application to undici-cache-redis version 2

This is a proposed integration, not an additional Memoria API. An Undici adapter can compose `CacheAPI` for response storage and management rather than subclassing Memoria classes.

Responses can use a hierarchy of hostname, path, method, and variant. The group entries have no response payload; variants hold the response:

```text
example.com
└── /user
    └── GET
        ├── variant A
        └── variant B
```

Deleting a method, path, or hostname then removes its variants through ordinary parent dependencies.

Before writing a variant, the adapter creates missing groups. If the variant needs a later deadline, it calls `updateValidity` from hostname down to method before writing the variant. A persistent variant requires persistent groups. Group deadlines need not shrink when their longest-lived variant is removed.

The adapter remains responsible for identifiers and `Vary` matching, HTTP freshness, complete bounded response bodies, revalidation, tag invalidation, and management operations. Tag invalidation composes listing and deletion. Variant lookup can use standard child listings; a dedicated remote operation is not currently supported.

### Compatibility considerations

Version 2's public API and migration tooling belong to the Undici adapter, not this library.

- Response updates and deletions still invalidate dependents.
- Expiration alone does not invalidate unrelated tagged entries. Express a real dependency with a parent so the dependent variant cannot outlive it.
- If an application maps a dependency to one variant, other variants do not become parents automatically. Self-parent references are ignored.
- A missing parent imposes no initial bound; creating it later applies the bound.
- Backend version and data-layout migration requirements belong to the selected provider package.
- Thread-ID routing requires a runtime with `postMessageToThread`; an already provisioned port avoids that requirement.

## Future improvements

- An independent native provider could reduce the memory used by entries and indexes.
- Serialized in-memory values could support exact byte accounting and alternative transfer strategies.
- Indexes supporting direct positional access could reduce repeated offset work in iterators.
- Additional remote operations need an explicit typed protocol contract, not access to private handlers.
