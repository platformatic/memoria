# Memoria design

Memoria is a dependency-aware cache for Node.js. Rewriting or deleting a parent invalidates its descendants. Existing parents bound a child's expiration.

The [API reference](../packages/memoria/README.md) documents the application API. Backend-specific storage behavior belongs to the [Valkey design](../packages/memoria-valkey/DESIGN.md).

## Public contracts

The interfaces in [`types.ts`](../packages/memoria/src/types.ts) define two contracts:

| Contract   | Responsibility                                                                           |
| ---------- | ---------------------------------------------------------------------------------------- |
| `Cache<T>` | Reads, writes, paginated lists, iterators, identity, lifecycle, and close notifications. |
| `Server`   | Identity, lifecycle status, and shutdown of a running server.                            |

`MemoryCache` implements `Cache` with local entries and indexes. `WorkerCache` implements the same interface over a message port. `ValkeyCache` implements it using Valkey and a generic internal cache, defaulting to memory. They are independent implementations, with no mandatory wrapper or separate provider layer.

`WorkerServer` implements `Server`. It holds a `Cache<T>`, creating a `MemoryCache` by default, and calls its public methods directly. Message decoding and operation selection belong to the transport. Cache semantics, validation, and pagination belong to the cache.

`cache.ts` contains the memory implementation. `worker.ts` contains the worker client and server. Valkey lives in `@platformatic/memoria-valkey`.

Applications and decorators depend on the interfaces and factories. JavaScript-private indexing, traversal, and transport methods are not subclass hooks.

## Ready instances and ownership

Cache options accept an optional Standard Schema v1 validator for values. Validation runs before writes can replace entries or invalidate descendants, and before returning values from reads, listings, or iterator pages. Metadata-only operations do not interpret values. Worker clients validate their own inputs and responses; hosted caches enforce their own schemas independently. Asynchronous validation is part of the accepted request lifetime and is drained during shutdown.

| Factory                                                 | Result                                                                     |
| ------------------------------------------------------- | -------------------------------------------------------------------------- |
| `createCache(options?)` / `createMemoryCache(options?)` | A ready `Cache<T>`, synchronously.                                         |
| `await createWorkerCache(options)`                      | A connected `Cache<T>`.                                                    |
| `await createValkeyCache(options)`                      | A connected `Cache<T>`.                                                    |
| `await createWorkerServer(options?)`                    | A running `Server` hosting the supplied cache or an implicit memory cache. |

Connection-bearing factories wait for readiness and release acquired resources on setup failure. Direct constructors are lower-level APIs and may require `connect()`.

Closing changes status from `ready` to `closing` before accepting more work, drains accepted operations, releases resources, and finishes at `closed`. Repeated `close()` calls return the same promise. Public methods use explicit `try/finally` blocks to retire accepted operations on success or failure.

All caches and worker servers implement `[Symbol.asyncDispose]()` by delegating to `close()`. `await using` therefore preserves the same draining, ownership, idempotency, and error semantics as explicit shutdown.

A server owns a cache it creates internally. A supplied cache is borrowed unless `closeCache: true` transfers responsibility:

```ts
import { createMemoryCache, createWorkerServer } from '@platformatic/memoria'

const cache = createMemoryCache({ ttl: 60_000 })
const server = await createWorkerServer({ cache, name: 'responses' })

// Stop users of the borrowed cache before closing it.
await server.close()
await cache.close()
```

A worker client's closure affects its own connection only. A Valkey cache owns its command connections and subscriptions. It closes the internal cache only when it owns it.

## Entries, parents, and tags

Entries contain a value, ID, parent IDs, tags, creation and update timestamps, and optional stale and expiration deadlines.

Names are well-formed Unicode without braces or `::`. IDs and parent IDs are non-empty; tags may be empty. Single colons are valid. Invalid names are rejected before rewriting existing data.

Parent IDs and tags are deduplicated. Self-parents are ignored. Multiple parents and cycles are supported.

Parents are dependencies: deleting any parent invalidates the child. Tags are selectors and do not propagate invalidation or expiration. A filter's outer items are alternatives; an inner array requires every tag. Empty groups and filters match nothing.

A parent need not exist. Deleting a virtual parent still traverses and removes its descendants. Applications can use this to define invalidation groups without artificial entries.

## Reads and lifetimes

```text
written              staleAt              expiresAt
   |------ fresh ------|------ stale ------|   gone
           ttl                staleTtl
```

`ttl` and `staleTtl` are non-negative safe integer milliseconds. Each independently falls back to the cache default. Zero fresh duration requests persistence, subject to parent bounds.

Fresh reads return the entry. Stale reads require `allowStale: true`. Missing or expired entries return `undefined`, regardless of physical cleanup timing.

`createdAt` survives replacement. `updatedAt` records the last write and determines listing order. `null` means no deadline.

In-memory values are shared references. Metadata arrays are copied to protect indexes. Worker values cross structured clone; Valkey values cross its configured serializer. Applications needing consistent behavior across implementations should treat values as immutable.

### The expiration bound

Expiration is the earliest of the requested deadline and finite deadlines of existing parents. Missing or persistent parents impose no bound.

Creating a formerly virtual parent with finite expiration lowers descendants that would outlive it. A descendant already within the bound stops that branch. Only `expiresAt` is bounded: `staleAt` may be later, but reads check expiration first.

Expiration does not cascade. Under the bound, descendants are already expired or expire with the parent. Becoming stale also invalidates nothing.

Bounds are not transactional. A concurrent write can miss a newly changed parent deadline. The original requested lifetime is not remembered and is not restored when a bound changes.

### Validity changes

`updateValidity` changes only expiration. Lowering a deadline propagates to descendants that would outlive it. Raising it is capped by parents and never extends descendants. Missing entries are ignored.

## Replacement and deletion

Replacement reads the old entry, retains its creation timestamp, removes the entry and descendants, computes the new parent bound, and writes the replacement and its indexes. Omitted tags and parents are dropped.

Deletion walks descendants even if the target has no entry. Each traversal tracks visited IDs to terminate cycles and avoid repeated shared descendants.

Rewrites are not atomic. Reads can miss between deletion and replacement; concurrent writes and deletes are not isolated.

The core exposes no change-notification API. Valkey publishes internal invalidations after mutations to discard peer copies; these are backend coordination messages.

## Listing and pagination

`list`, `listByTags`, and `children` return IDs or complete entries with `withValues: true`. Stale entries are included. `expired: true` exposes physically retained expired memory entries.

Each method validates and applies `offset` and `limit`. Recursive children are ordered within each level, exclude the starting ID, and visit descendants once. Results are ordered by `updatedAt`; Valkey additionally uses ID to break timestamp ties.

Iterators translate `batchSize` and `offset` into independent page reads. Each page participates in shutdown tracking; suspended or abandoned iterators hold no pending operation or backend cursor. Each page may repeat selection and sorting. Concurrent mutations can cause skipped or repeated items.

The server forwards listing options to its cache exactly as it forwards get/set arguments. It does not collect iterator results or duplicate pagination validation.

## In-memory cleanup and capacity

`MemoryCache` holds entry, parent, and tag maps and a deadline heap. The deadline map identifies the current record for each ID; stale heap records are discarded or compacted.

A single unreferenced timer targets the next expiration. `expirationResolution` rounds cleanup upward. Each callback removes a bounded batch and reschedules. Reads still reject expired entries immediately.

`maxEntries` counts real entries, not virtual parents. Before rejecting a new ID with `MEMORIA_FULL`, the cache reclaims expired entries. It never evicts live entries to make room.

## Worker transport

The topology is a star. Each `WorkerCache` has a channel to a `WorkerServer`. Clients do not discover servers or start worker threads. After a connection loss, the client rejects outstanding operations and enters `reconnecting`. Each attempt uses a new channel or a fresh port from the caller's resolver. A fixed port cannot be reopened.

The client retains its identity and request sequence across handshakes. It never replays requests: a server may have applied a write before losing the reply. The initial handshake fails fast, and explicit closure cancels recovery.

Thread-ID setup creates a channel, transfers one port with the server name to the explicit host, and waits for readiness on the other port. Supplied `messagePort` setup skips thread routing but still waits for confirmation. The other end must already be attached by transport setup.

`name` defaults to `'default'`; it is valid only with a thread ID. Only thread-ID routing needs `postMessageToThread`. `connectTimeout` bounds readiness; optional `requestTimeout` bounds individual replies.

### Operations and messages

`Operation<T>` describes the seven standard requests; `Response<T, O>` describes their results. `WorkerCache` attaches a correlation ID and its own instance ID as the wire source. `WorkerServer` switches on the operation and directly calls the corresponding cache method.

Storage implementations have no `dispatch` method. `WorkerCache` has a private request helper for message correlation, timeout handling, and port references, not an execution wrapper around cache semantics.

Errors carry their code explicitly because structured clone does not preserve custom properties. Unsupported message kinds are rejected. Serialization and message handlers remain private.

The client references its port while requests are pending, then unreferences it. The server keeps its host thread alive until shutdown.

### Disconnection and shutdown

When a connection is lost, `WorkerCache` rejects outstanding requests and any new requests made while `reconnecting` with `MEMORIA_DISCONNECTED`. Once the client returns to `ready`, it accepts new requests without replaying interrupted ones.

If reconnection is disabled, impossible, or out of attempts, the client closes permanently. Subsequent requests fail with `MEMORIA_CLOSED`.

A timeout does not roll back remote work. With no timeout, a nonresponsive peer can leave a request pending indefinitely.

The server stops accepting requests, drains accepted work, closes ports, and closes its cache if owned.

## Lifecycle notifications

Cache implementations use `EventEmitter` with `captureRejections: true` for `onClose`. Notifications occur after cleanup; listener promises are not awaited.

Synchronous listener throws propagate and stop subsequent listeners. Promise rejections emit an unhandled `error` event, normally terminating the process. Listeners must handle their own failures.

## Composition and guarantees

A custom cache implements `Cache<T>` and can be passed directly to a server. A decorator delegates public methods and preserves metadata, dependency traversal, lifetime bounds, pagination, and lifecycle. Additional application methods compose this API; the worker protocol has no custom-operation extension mechanism.

Memoria is a cache, not a transactional database. Applications must rebuild missing data. In-memory data does not survive loss of its host. Backend invalidations and physical cleanup can be delayed. Application errors have stable codes and retain underlying failures as `cause`.

## Application to undici-cache-redis version 2

An Undici adapter can compose `Cache` for response storage and management. This is a proposed integration, not another Memoria API.

Responses can use hostname, path, method, and variant dependencies:

```text
example.com
└── /user
    └── GET
        ├── variant A
        └── variant B
```

Deleting a group invalidates its variants. Before storing a variant, create missing groups and extend group deadlines from hostname to method when necessary. Persistent variants need persistent groups. Group deadlines need not shrink when their longest-lived variant disappears.

The adapter owns identifier construction, `Vary` matching, HTTP freshness, complete bounded response bodies, revalidation, and management operations. Tag invalidation combines listing and deletion; variant lookup uses child listings.
