# @platformatic/memoria

A dependency-aware cache for Node.js and worker threads. The core package does not depend on Valkey.

```sh
pnpm add @platformatic/memoria
```

```js
import { createCache } from '@platformatic/memoria'

await using cache = createCache({ ttl: 60_000 })
await cache.set('user:1', { name: 'Ada' })
const entry = await cache.get('user:1')
console.log(entry?.value)
```

The cache is ready immediately. `await using` closes it at the end of the scope. You can also call `await cache.close()` explicitly.

This README contains the complete core API reference. See the [root guide](../../README.md) for dependency and expiration examples, the [design](../../docs/design.md) for implementation decisions, and [Contributing](../../CONTRIBUTING.md) for development.

Memoria is ESM with TypeScript declarations. `Cache<T>` is the common interface implemented by `MemoryCache<T>`, `WorkerCache<T>`, and `ValkeyCache<T>`. `WorkerServer<T>` implements `Server`.

## Cache API

| Factory                                                      | Result     | Implementation                                               |
| ------------------------------------------------------------ | ---------- | ------------------------------------------------------------ |
| `createCache<T>(options?: MemoryCacheOptions<T>)`            | `Cache<T>` | Ready in-memory cache.                                       |
| `createMemoryCache<T>(options?: MemoryCacheOptions<T>)`      | `Cache<T>` | Same as `createCache`.                                       |
| `await createWorkerCache<T>(options: WorkerCacheOptions<T>)` | `WorkerCache<T>` | Connected worker client.                                     |
| `await createValkeyCache<T>(options: ValkeyCacheOptions<T>)` | `ValkeyCache<T>` | Connected Valkey cache, from `@platformatic/memoria-valkey`. |

Factories return usable instances. No wrapper or separate initialization call is required. The exported `WorkerCache` and `ValkeyCache` constructors are lower-level APIs: call `connect()` before using those instances.

### Optional schemas

All cache options extend `CacheOptions<T>`, whose optional `schema` implements `StandardSchemaV1<NoInfer<T>, T>` from `@standard-schema/spec`. The schema's output determines the inferred cache value type; its input must be compatible with that same type. A generic type argument alone does not enable runtime validation.

For example, compatible Zod schemas implement Standard Schema directly:

```ts
import { z } from 'zod'
import { createCache } from '@platformatic/memoria'

await using cache = createCache({ schema: z.object({ name: z.string() }) })
await cache.set('user:1', { name: 'Ada' })
```

Validator libraries belong to the application, not Memoria's dependencies. TypeBox requires an application-level Standard Schema adapter; see the [TypeBox example](../../README.md#typebox). Raw TypeBox schemas, compiled validators, and JSON Schema objects are not accepted directly.

Every `set()` validates the value before replacing entries or invalidating descendants. Every returned entry value is validated, including memory and internal-cache hits, worker responses, value-bearing list methods, and iterator pages. ID-only operations and metadata changes do not validate values. The implicit internal cache of a Valkey cache stores `Entry<T>` values and does not inherit the outer value schema.

Both synchronous and asynchronous validators are supported. Successful validation uses the returned `value`. Use matching input/output types and idempotent, side-effect-free transformations: reads and composed caches can validate a value multiple times. Worker schemas stay in their own thread; configure the hosted cache to enforce validation for every client.

Shutdown waits for accepted asynchronous validations. Worker request timeouts cover the transport exchange, not time spent in the validator.

Invalid schemas reject construction with `MEMORIA_INVALID_OPTIONS`. Invalid values and validator exceptions reject with `MEMORIA_VALIDATION_FAILED`; `cause` retains Standard Schema issues or the original exception. A validation failure does not roll back earlier operations in a multi-operation workflow.

See the [root schema examples](../../README.md#validate-cached-values) for Zod, TypeBox, Valibot, type inference, and schema generation from existing TypeScript models.

### Entries and names

```ts
interface Entry<T = unknown> {
  id: string
  value: T
  metadata?: unknown
  parentIds: string[]
  tags: string[]
  createdAt: number
  updatedAt: number
  staleAt: number | null
  expiresAt: number | null
}
```

Timestamps are Unix milliseconds. `createdAt` survives a rewrite; `updatedAt` records the last write. `null` means that deadline is absent.

Names must be well-formed Unicode without `{`, `}`, or `::`. IDs and parent IDs must be non-empty. Empty tags and single colons are valid.

Use ordinary JavaScript objects, arrays, and primitive values in both memory and Valkey so values remain portable between backends. Custom prototypes and methods are not preserved by serialization. Getters can become ordinary properties containing their evaluated values; functions are not supported. In-memory values are passed by reference, but applications should not depend on custom behavior being retained. Metadata arrays are copied on reads. Values sent between threads must support structured clone; Valkey values must support the configured serializer (MessagePack by default).

### Reading and changing entries

| Method                                 | Behavior                                                                                                                                |
| -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `get(id, options?: GetOptions)`        | Returns `Entry<T>` or `undefined`. Stale entries require `allowStale: true`; expired entries are never returned.                        |
| `set(id, value, options?: SetOptions)` | Creates or fully replaces an entry and invalidates its descendants. Omitted parents and tags are dropped.                               |
| `delete(id)`                           | Removes the entry and descendants. Missing IDs and virtual parents are supported.                                                       |
| `deleteByTags(tags)`                   | Removes entries matching the same filter as `listByTags()` and their descendants. Returns `Promise<void>`.                              |
| `updateValidity(id, expiresAt)`        | Changes expiration without rewriting the value. Accepts an absolute safe integer timestamp or `null`. Does nothing for a missing entry. |

All methods return promises. `SetOptions` accepts `metadata?: unknown`, `parentIds?: readonly string[]`, `tags?: readonly string[]`, `ttl?: number`, and `staleTtl?: number`.

Parent IDs and tags are deduplicated. Self-parents are ignored; cycles and multiple parents are supported. Deleting any parent invalidates its descendants. Tags create no dependency.

`ttl` is the fresh duration and `staleTtl` is the additional stale duration, both in non-negative safe integer milliseconds. Each falls back independently to the cache default. `ttl: 0` requests persistence, subject to existing parent deadlines.

A newly created parent bounds entries that already name it. Lowering expiration propagates to descendants that would outlive it. Raising expiration is capped by parents and never extends descendants. Validity updates leave `createdAt`, `updatedAt`, and `staleAt` unchanged. Expiration itself does not cascade.

### Namespaces

`cache.namespace<T>(name, { ttl, staleTtl, metadata })` returns a `Cache<T>` view of the same backend. All defaults are optional. A write can override the view's TTLs, which otherwise fall back to the root cache.

```ts
await using cache = createCache()
const users = cache.namespace<string>('users', { ttl: 60000, metadata: { entity: 'user' } })
const pages = cache.namespace<string>('pages')

await users.set('42', 'Ada', { metadata: { source: 'import' } })
await users.getMetadata('42') // { entity: 'user', source: 'import' }
await pages.set('home', 'Welcome, Ada', { parentIds: [users.ref('42')], tags: ['public'] })
await cache.get('users/42') // Same entry as users.get('42'), with its absolute ID.
await users.list() // ['42']
users.belongsTo('users/42') // true
await users.delete('42') // Also invalidates pages/home.
```

`set()` uses the view's default metadata when the write omits it or passes `undefined`. If both values are plain objects, `set()` merges their top-level properties, with the write taking precedence. Otherwise the supplied value replaces the default, including `null`. Root writes ignore view defaults. `updateMetadata()` replaces metadata outright, and `undefined` removes it.

Views accept and return local IDs. `ref(id)` builds an absolute ID and `belongsTo(absoluteId)` checks the mapping without reading storage. Parent IDs and public tags are always absolute. Listings and iterators select entries in the view before pagination. Recursive child traversal can cross other namespaces to reach matching descendants.

The default formatter joins the name and ID with `/`. The mapper splits at the first slash, so `client:users/profile/42` has namespace `client:users` and local ID `profile/42`.

To customize the format, pass `namespace.formatter(name, id)` and `namespace.mapper(absoluteId)` when creating the client. The mapper must reverse the formatter, returning `{ namespace, id }` or `undefined` for unscoped IDs. Writes through the root also use the mapper.

Configure compatible mappings on clients sharing a backend. `WorkerCache` sends absolute IDs and internal tags, so the worker server needs no mapping functions. Views share the root's schema, lifecycle and discovery record. Calling `namespace()` on a view selects a sibling. Close the root to release resources.

Namespace methods that delegate directly to the root return its promise. Invalid local IDs, tag filters, or custom mappings can throw synchronously before delegation.

### Application metadata

Metadata has type `unknown`. Narrow it before accessing its properties.

```ts
await using cache = createCache<string>()
await cache.set('page', 'Welcome', { metadata: { revision: 1 } })
await cache.updateMetadata('page', { revision: 2 })
const metadata = await cache.getMetadata('page') // { revision: 2 }
```

`get()` and listings with `withValues: true` include `entry.metadata` when present. `getMetadata(id, options)` follows the same `allowStale` rules as `get()` and returns `undefined` if the entry or its metadata is unavailable.

`updateMetadata(id, metadata)` replaces the metadata without changing the value, timestamps, deadlines, tags or descendants. Missing and expired entries are ignored. Pass `undefined` to clear metadata. A full `set()` also clears omitted metadata. Neither metadata method validates the value. Treat metadata objects as immutable: memory stores them by reference, and workers require structured-cloneable data.

### Listing and iterating

| Array method                                  | Async iterator counterpart                                |
| --------------------------------------------- | --------------------------------------------------------- |
| `list(options?: BaseListOptions)`             | `listIterator(options?: IteratorOptions)`                 |
| `listByTags(tags, options?: BaseListOptions)` | `listByTagsIterator(tags, options?: IteratorOptions)`     |
| `children(id, options?: ChildrenOptions)`     | `childrenIterator(id, options?: ChildrenIteratorOptions)` |

Array methods return `Promise<ListItem<T, O>[]>`. Iterators yield the same item type. By default an item is an ID; `withValues: true` returns `Entry<T>`.

| Option       | Default                   | Meaning                                                                                                  |
| ------------ | ------------------------- | -------------------------------------------------------------------------------------------------------- |
| `withValues` | `false`                   | Include metadata and values.                                                                             |
| `expired`    | `false`                   | Include expired entries still physically present in memory. Stale entries are included normally.         |
| `recursive`  | `false`                   | Children only: visit all descendants, once each, excluding the starting ID.                              |
| `offset`     | `0`                       | Skip this many results; non-negative safe integer.                                                       |
| `limit`      | `Number.MAX_SAFE_INTEGER` | Array methods: maximum result count; non-negative safe integer, including zero.                          |
| `batchSize`  | `10`                      | Iterators: number of items fetched per page; positive safe integer. Iterators continue until exhaustion. |

`ListOptions` is the wire-operation shape with required `offset` and `limit`; application-facing array methods use `BaseListOptions` or `ChildrenOptions`.

```ts
const page = await cache.list({ offset: 20, limit: 10, withValues: true })
for await (const entry of cache.listByTagsIterator(['public', ['user', 'profile']], { withValues: true })) {
  console.log(entry.id, entry.updatedAt)
}
```

`TagFilter` is `readonly (string | readonly string[])[]`: outer items are alternatives; an inner array requires every tag. An empty group or filter matches nothing.

`await users.deleteByTags(['inactive', ['trial', 'expired']])` selects entries in `users` tagged `inactive` or tagged both `trial` and `expired`. Deletion cascades to descendants even in other namespaces. The operation collects matching IDs before deleting them and is not atomic.

Memory deletions yield to the event loop every 128 visited entries. Valkey discovers the dependency graph before removing entries and processes roots and descendants with concurrency limited to 16 entry operations.

Results are ordered by `updatedAt`, oldest first. Recursive children are ordered within each level. Iterators request pages without retaining a backend cursor. Concurrent changes can cause skipped or repeated items. Listings are not snapshots.

## Lifecycle and ownership

Both `Cache` and `Server` expose `id`, `status`, `close()`, and `[Symbol.asyncDispose]()`. Each instance has its own ID. Status is `ready`, `closing`, or `closed`. Worker and [Valkey clients](../memoria-valkey/README.md#reconnection) can also be `reconnecting`.

Closing rejects new work, drains accepted operations, and releases owned resources. Repeated calls return the same promise. A closed instance cannot be reopened.

`[Symbol.asyncDispose]()` delegates to `close()` and returns the same promise. Use `await using`, not synchronous `using`, because cleanup is asynchronous. Disposal runs on normal scope exit and when the scope throws; cleanup errors are not swallowed. If both the scope and cleanup throw, JavaScript reports a `SuppressedError`.

```js
await using server = await createWorkerServer({ name: 'shared' })
// The server and its owned cache close when this scope exits.
```

`MemoryCache`, `WorkerCache`, `WorkerServer`, and `ValkeyCache` all support asynchronous disposal with the same ownership rules as explicit closure.

`Cache.onClose(listener)` returns an unsubscribe function. The listener receives `undefined` on success or the closure/disconnection error. Listener promises are not awaited. Synchronous throws stop later listeners; rejected listener promises emit an unhandled `error` event, normally terminating the process. Listeners must handle their own failures.

A worker server owns a cache it creates internally. A supplied cache is borrowed unless `closeCache: true` transfers shutdown responsibility:

```ts
import { createMemoryCache, createWorkerServer } from '@platformatic/memoria'

const cache = createMemoryCache({ maxEntries: 1000 })
const server = await createWorkerServer({ cache, closeCache: true })
await server.close() // Also closes cache.
```

When borrowing, close the server before closing its cache. Closing a `WorkerCache` disconnects only that client; it does not close the server or its cache.

## Memory cache options

`new MemoryCache<T>(options?: MemoryCacheOptions<T>)` creates a ready in-memory cache. Prefer `createCache()` or its alias `createMemoryCache()`. All accept the optional `schema` above.

`await cache.listCaches()` returns `{ id, name, size }` for each discoverable memory cache in the current thread. Names need not be unique. Size includes stale entries but excludes expired ones. `await cache.pruneEmptyCaches()` removes discovery records for empty caches and returns their IDs. It does not close live caches. Their next successful write registers them again. Closing a cache unregisters it immediately. The registry holds strong references: close discoverable caches when they are no longer needed, or prune them when empty. Implicit Valkey copies are hidden; a supplied memory cache keeps its own discovery settings.

Both methods are available through a worker client and operate in the hosting cache's thread. Namespace views delegate discovery and pruning to their root; they do not restrict the results to the namespace. Worker clients return memory cache records or Valkey prefix records, depending on the hosted backend.

| Option                 | Default   | Meaning                                                                                   |
| ---------------------- | --------- | ----------------------------------------------------------------------------------------- |
| `name`                 | Unset     | Optional display name for discovery.                                                      |
| `discoverable`         | `true`    | Include this cache in `listCaches()` results.                                             |
| `ttl`                  | `0`       | Fresh duration in milliseconds.                                                           |
| `staleTtl`             | `0`       | Additional stale duration in milliseconds.                                                |
| `maxEntries`           | Unlimited | Reject a new ID with `MEMORIA_FULL` if reclaiming expired entries does not free capacity. |
| `expirationResolution` | `1`       | Cleanup granularity in milliseconds; zero also uses 1 ms.                                 |

All numeric options are non-negative safe integers. Live entries are not evicted to make room.

## Workers

`await createWorkerServer<T>(options?: ServerOptions<T>)` returns `Server` and starts listening in the calling thread. Its options are `name?: string`, `cache?: Cache<T>`, and `closeCache?: boolean`. By default it creates a `MemoryCache`.

`new WorkerServer<T>(options?: ServerOptions<T>)` starts listening immediately as well. `new WorkerCache<T>(options: WorkerCacheOptions<T>)` requires `await cache.connect()` before use; `connect(): Promise<void>` waits for the handshake. Prefer `createWorkerCache()`, which also releases resources if setup fails.

Hosting a server registers a listener on the thread-level `process` event `workerMessage`, used by Node.js `postMessageToThread`. This hook is shared by all libraries in that thread, not private to Memoria. Memoria handles only its connection messages with a matching server name and leaves other messages and listeners alone. Use distinct names for servers in the same thread. Closing a server removes only its own listener. Applications must not remove all `workerMessage` listeners or consume and close ports intended for Memoria.

```ts
// Host thread:
import { createWorkerServer } from '@platformatic/memoria'
const server = await createWorkerServer({ name: 'responses' })

// Connecting thread:
import { createWorkerCache } from '@platformatic/memoria'
const cache = await createWorkerCache({ threadId: hostThreadId, name: 'responses' })
```

`WorkerCacheOptions` requires exactly one of `threadId` and `messagePort`. Supply a number or `MessagePort`, respectively, or a zero-argument function returning that value or a promise for it. The client calls the function for the first connection and every reconnect attempt. Each supplied port must already have the server attached at its other end.

`name` defaults to `'default'` and is valid only with `threadId`. Thread-ID routing requires `postMessageToThread` (Node.js 22.22+ on 22.x or 24.6+ on 24.x). `connectTimeout` defaults to 5000 ms; `requestTimeout` is disabled unless supplied. Both accept non-negative safe integer milliseconds.

### Worker reconnection

`Cache<T>` exposes optional `onDisconnect` and `onReconnect` methods. Both are always available on the `WorkerCache<T>` returned by `createWorkerCache()`.

The factory rejects a failed initial connection without retrying. After a successful connection, a client can reconnect to the same thread or use a resolver to find a replacement. Memoria does not start workers. A closed port cannot be reused: a static `messagePort` causes permanent closure on disconnect. Use `messagePort: () => acquirePort()` to supply a fresh port each time.

```js
const cache = await createWorkerCache({
  threadId: () => currentWorker.threadId,
  name: 'responses',
  reconnectAttempts: 5,
  reconnectInterval: attempt => Math.min(1000 * 2 ** (attempt - 1), 30000)
})

cache.onDisconnect(error => console.warn(error.code))
cache.onReconnect(() => console.log('Worker cache ready'))
```

- `reconnectAttempts` defaults to `Infinity`. A non-negative safe integer limits attempts per disconnect. `0` disables retries. Success resets the count.
- `reconnectInterval` defaults to `1000` ms. A function receives the attempt number starting at `1`. Each delay, including the first, must be an integer from `0` to `2147483647` ms. A thrown error or invalid result ends retries with `MEMORIA_INVALID_OPTIONS`. `connectTimeout` covers resolution and the readiness handshake for each attempt.
- `onDisconnect` fires once when the client enters `reconnecting`. Pending and new operations reject with `MEMORIA_DISCONNECTED`. No request is queued or replayed. A timed-out or interrupted write may already have taken effect.
- `onReconnect` fires after the same instance returns to `ready`. Both listeners return unsubscribe functions. `onClose` fires only on permanent closure, with the last error if attempts ran out. `close()` cancels recovery. Subsequent requests reject with `MEMORIA_CLOSED`.

The server keeps its host thread alive. Idle worker clients and in-memory expiration timers do not.

## Custom caches

Implement `Cache<T>` or decorate an existing cache and pass it to `createWorkerServer({ cache })`. Implement the full API, including paginated lists, iterators, lifecycle, asynchronous disposal, and close notifications. `[Symbol.asyncDispose]()` should delegate to `close()`. Preserve dependency and expiration semantics. No inheritance is required.

There is no public operation dispatcher. Wire `Operation` and `Response` types describe the worker transport; they are not storage extension points. Indexing, traversal, serialization, and transport handlers are private.

## Valkey and Redis

See [`@platformatic/memoria-valkey`](../memoria-valkey/README.md) for connections, tracking, serialization, and server composition, and its [design](../memoria-valkey/DESIGN.md) for storage details.

## Errors

Check `error.code`; do not rely on `instanceof` across workers. `MemoriaError(message, code, cause?)` retains underlying failures. Worker replies carry error codes explicitly.

| Code                            | Meaning                                                                                        |
| ------------------------------- | ---------------------------------------------------------------------------------------------- |
| `MEMORIA_INVALID_OPTIONS`       | Invalid names, durations, pagination, or option combinations.                                  |
| `MEMORIA_NOT_CONNECTED`         | A connection-bearing class was used before `connect()` completed. Prefer its async factory.    |
| `MEMORIA_CLOSED`                | Operation during or after closure.                                                             |
| `MEMORIA_INITIALIZATION_FAILED` | Server startup failed.                                                                         |
| `MEMORIA_CONNECT_FAILED`        | Connection or readiness failed.                                                                |
| `MEMORIA_DISCONNECTED`          | The connection was lost.                                                                       |
| `MEMORIA_TIMEOUT`               | No reply before the request deadline; remote work is not rolled back.                          |
| `MEMORIA_UNKNOWN_MESSAGE`       | Unsupported wire operation.                                                                    |
| `MEMORIA_UNSUPPORTED_OPERATION` | The hosted cache does not support discovery or pruning.                                        |
| `MEMORIA_SERIALIZATION_FAILED`  | A message or value could not be cloned or decoded.                                             |
| `MEMORIA_VALIDATION_FAILED`     | A value did not match the configured schema, or validation threw. Inspect `cause` for details. |
| `MEMORIA_FULL`                  | In-memory capacity exhausted.                                                                  |
| `MEMORIA_CLOSE_FAILED`          | Resource cleanup failed; inspect `cause`.                                                      |

Backend-specific errors are documented by the Valkey package. Its server factory retains simultaneous startup and cleanup failures in an `AggregateError` cause.

## Validation helpers

`@platformatic/memoria/validators` exports `validateSchema(schema): void` and `validateValue(schema, value): Promise<T>` with the same schema contracts and error behavior described above.

It also exports `isValidName(value, allowEmpty = false): value is string`, `validateName(value, kind): void`, `validateEntryNames(id, options): void`, and `validateTagFilter(tags): void`. `kind` is `'id'`, `'parentId'`, `'tag'`, or `'prefix'`. The throwing helpers report invalid names with `MEMORIA_INVALID_OPTIONS`.
