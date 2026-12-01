# API reference

Detailed options, lifecycle rules, worker setup, and provider contracts for Memoria. For installation and a first example, start with the [README](../README.md).

The package is ESM with TypeScript declarations. Application code uses `CacheAPI`; providers implement `ProviderAPI`, and servers implement `ServerAPI`.

**Contents:** [Cache](#cache-api) · [Lifecycle](#lifecycle-and-ownership) · [Providers and workers](#providers-and-workers) · [Custom providers](#custom-providers) · [Valkey/Redis](#valkey-and-redis) · [Errors](#errors).

## Cache API

| Factory                                                      | Result        | Where operations run                                         |
| ------------------------------------------------------------ | ------------- | ------------------------------------------------------------ |
| `createCache<T>(options?: CacheOptions<T>)`                  | `CacheAPI<T>` | In a new in-memory provider, or a supplied `ProviderAPI<T>`. |
| `await createWorkerCache<T>(options: WorkerProviderOptions)` | `CacheAPI<T>` | In the provider hosted by the selected server.               |

`Cache` itself has no thread ID, port, handshake, or transport timeout. The worker factory connects a `WorkerProvider` and passes it to the same cache implementation.

`CacheOptions` accepts a supplied `provider` and `ownsProvider`, or the in-memory provider options described below. Provider defaults such as `ttl` cannot be combined with a supplied provider: configure those on the provider itself.

### Entries and names

```ts
interface Entry<T = unknown> {
  id: string
  value: T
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

Local in-memory values are passed by reference: mutating an object returned by `get()` changes what subsequent readers see. Values sent between threads must support structured clone.

### Reading and changing entries

| Method                                                          | Behavior                                                                                                                            |
| --------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `get(id, options?: GetOptions): Promise<Entry<T> \| undefined>` | Returns a fresh entry, or a stale one with `allowStale: true`. Missing and expired entries return `undefined`.                      |
| `set(id, value, options?: SetOptions): Promise<void>`           | Creates or fully replaces an entry. A rewrite deletes its descendants; omitted parents and tags are dropped.                        |
| `delete(id): Promise<void>`                                     | Removes the entry and all descendants, including children that refer to an ID with no entry of its own. Missing IDs are not errors. |
| `updateValidity(id, expiresAt: number \| null): Promise<void>`  | Changes the absolute expiration without a rewrite. Does nothing for a missing entry. Leaves `updatedAt` and `staleAt` unchanged.    |

`SetOptions` accepts `parentIds?: readonly string[]`, `tags?: readonly string[]`, `ttl?: number`, and `staleTtl?: number`. Parent IDs and tags are deduplicated. A self-parent is ignored; cycles and multiple parents are supported. Tags select entries for lookup and create no dependency.

`ttl` is the fresh duration; `staleTtl` is the additional stale duration. Both are non-negative safe integer milliseconds and fall back independently to provider defaults. `ttl: 0` requests a persistent entry. An existing parent's expiration can still shorten it.

A newly created parent also bounds entries that already name it. Lowering a deadline propagates to descendants that would outlive it; raising it is capped by existing parents and never extends descendants. Expiration itself does not cascade.

### Listing and iterating

| Array method                                         | Async iterator counterpart                                | Selection                                                  |
| ---------------------------------------------------- | --------------------------------------------------------- | ---------------------------------------------------------- |
| `list(options?: ListOptions)`                        | `listIterator(options?: IteratorOptions)`                 | All entries                                                |
| `listByTags(tags: TagFilter, options?: ListOptions)` | `listByTagsIterator(tags, options?: IteratorOptions)`     | Entries matching the filter                                |
| `children(id, options?: ChildrenOptions)`            | `childrenIterator(id, options?: ChildrenIteratorOptions)` | Direct children, or all descendants with `recursive: true` |

Array methods return `Promise<ListItem<T, O>[]>`; iterators return `AsyncIterableIterator<ListItem<T, O>>`, where `O` is the options type. By default each item is an ID. With `withValues: true` it is an `Entry<T>`.

| Option       | Default | Meaning                                                                                          |
| ------------ | ------- | ------------------------------------------------------------------------------------------------ |
| `withValues` | `false` | Include metadata and values.                                                                     |
| `expired`    | `false` | Include expired entries still physically present in memory. Stale entries are already included.  |
| `recursive`  | `false` | Children only. Each descendant appears once in a recursive listing; the starting ID is excluded. |
| `batchSize`  | `10`    | Iterators only; positive safe integer.                                                           |
| `offset`     | `0`     | Iterators only; non-negative safe integer.                                                       |

`TagFilter` is `readonly (string | readonly string[])[]`: outer items are alternatives; tags within an inner array must all match. An empty group or filter matches nothing.

```ts
// Entries tagged "public", or tagged both "user" and "profile".
for await (const entry of cache.listByTagsIterator(['public', ['user', 'profile']], { withValues: true })) {
  console.log(entry.id, entry.updatedAt)
}
```

Results are ordered by `updatedAt`, oldest first. Recursive children are ordered within each level. Iterators fetch pages on demand without a provider-side cursor. Concurrent writes can cause skipped or repeated results. A rewrite is not atomic, and concurrent modifications are not isolated.

### Events

`subscribe(listener: CacheListener): Unsubscribe` observes cache changes, including this cache's own. Call the returned zero-argument function to unsubscribe.

| `CacheEvent.type`   | Meaning                                                                                                                              |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `create` / `update` | A new entry was written / an existing entry was replaced. A rewrite emits `delete` for descendants but only `update` for its own ID. |
| `delete`            | This entry was explicitly or recursively removed.                                                                                    |
| `updateValidity`    | This entry's expiration actually changed.                                                                                            |
| `expire`            | The in-memory provider physically removed an expired entry.                                                                          |

`CacheListener` receives `{ type, id, source }`. `id` identifies the entry; `source` identifies the initiating cache, or the provider for background expiration. The requesting cache receives an operation's events before its promise resolves, but asynchronous listener completion is not awaited. There is no global event order across caches.

Listeners need not repeat invalidation. Synchronous throws and rejected listener promises are reported with `process.emitWarning()` without stopping other listeners.

## Lifecycle and ownership

Factories return ready instances. Use `await` for factories that establish connections or start a server; do not make a separate lifecycle call afterward.

| Member                   | Contract                                                                                                                                                                               |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id: string`             | Available on `CacheAPI` and `ServerAPI`. Identifies the instance for its lifetime. Two caches sharing a provider have different IDs.                                                   |
| `status`                 | `ready`, `closing`, or `closed`.                                                                                                                                                       |
| `close(): Promise<void>` | Rejects new operations, drains accepted work, and releases owned resources. Repeated calls share a promise. A closed instance cannot be reopened.                                      |
| `onClose(listener)`      | Available on `CacheAPI` and `ProviderAPI`. Returns an unsubscribe function. The listener runs after closure, receiving `undefined` on success or an error on failure or disconnection. |

A cache or server always owns a provider it creates internally. A supplied provider is borrowed by default. Set `ownsProvider: true` to transfer its shutdown responsibility:

```ts
import { createCache, createProvider } from '@platformatic/memoria'

const provider = createProvider({ maxEntries: 1000 })
const cache = createCache({ provider, ownsProvider: true })
await cache.close() // Also closes provider.
```

`createWorkerCache()` owns its worker provider. Closing that cache closes its connection, not the server's provider.

When sharing a borrowed provider, close the caches and server before closing the provider. Cache close listeners are notified after owned-provider cleanup finishes.

## Providers and workers

`createProvider<T>(options?: ProviderOptions)` returns a ready in-memory `ProviderAPI<T>`.

| Provider option        | Default   | Meaning                                                                         |
| ---------------------- | --------- | ------------------------------------------------------------------------------- |
| `ttl`                  | `0`       | Default fresh duration in milliseconds.                                         |
| `staleTtl`             | `0`       | Default additional stale duration in milliseconds.                              |
| `maxEntries`           | Unlimited | A new ID fails with `MEMORIA_FULL` if expired entries cannot free enough space. |
| `expirationResolution` | `1` ms    | Granularity of in-memory cleanup; `0` also uses 1 ms.                           |

All numeric provider options accept non-negative safe integers.

`await createWorkerServer<T>(options?: ServerOptions<T>)` starts a server in the calling thread and returns `ServerAPI`. It uses a new in-memory provider by default. Pass `{ provider }` to expose an existing ready provider, and `ownsProvider: true` only if the server should close it.

```ts
// In the host thread:
import { createWorkerServer } from '@platformatic/memoria'

const server = await createWorkerServer({ name: 'responses' })
// During shutdown:
await server.close()
```

```ts
// In a connecting thread, while the host server is running:
import { createWorkerCache } from '@platformatic/memoria'

const cache = await createWorkerCache({ threadId: hostThreadId, name: 'responses' })
try {
  await cache.set('worker:status', 'ready')
} finally {
  await cache.close()
}
```

For lower-level composition, `await createWorkerProvider<T>(options)` returns a connected `ProviderAPI<T>` that can be supplied to `createCache()`.

`WorkerProviderOptions` requires exactly one of `threadId` and `messagePort`. A supplied port must already have a server attached at its other end. The factory still waits for the server's readiness confirmation. There is no public server method for manufacturing ports.

`name` defaults to `'default'` and applies only with `threadId`. The thread-ID path uses `postMessageToThread` (Node.js 22.22+ on the 22.x line or 24.6+ on the 24.x line). `connectTimeout` defaults to 5000 ms; `requestTimeout` is disabled unless supplied. Both accept non-negative safe integer milliseconds.

A failed handshake rejects the factory and releases its resources. An unexpected disconnect rejects pending requests with `MEMORIA_DISCONNECTED` and closes the cache. A timed-out operation may still have changed data. There is no automatic discovery, worker creation, reconnection, or retry by these factories.

The server keeps its host thread alive until closed. An in-memory provider timer or idle remote cache, even with subscribers, does not keep its thread alive.

## Custom providers

Implement `ProviderAPI<T>` or wrap an existing implementation. Pass it to `createCache({ provider })` or `createWorkerServer({ provider })`. The contract is structural: providers need not inherit from a Memoria class or share its internal state.

| Member                        | Responsibility                                                                                                                       |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `status`                      | Report the provider's lifecycle state. A supplied provider must already be ready.                                                    |
| `dispatch(operation, source)` | Execute a typed `ProviderOperation<T>` and return its corresponding `ProviderResult<T, O>`. Preserve the source in generated events. |
| `subscribe(listener)`         | Observe applied changes; return an unsubscribe function.                                                                             |
| `onClose(listener)`           | Observe completed shutdown; return an unsubscribe function.                                                                          |
| `close()`                     | Reject new operations, drain accepted work, and close owned resources once.                                                          |

`ProviderOperation` covers get, set, delete, validity changes, and the three listing operations. Operation discriminants use `Protocol` constants. Listing operations receive explicit `offset` and `limit`; each dispatch returns one page. `Cache` builds iterators from these pages.

Compose application-specific adapters around `CacheAPI` for additional application methods. A provider wrapper can intercept standard operations and delegate the rest through `dispatch()`. It must preserve cache semantics, event delivery, and ownership.

There are no subclass extension hooks. Traversal, local indexing, cleanup, serialization, and transport handlers are private implementation details. The current operation union does not define a custom-request extension mechanism.

## Valkey and Redis

For sharing entries across processes or hosts, use [`@platformatic/memoria-providers-valkey`](../packages/memoria-providers-valkey/README.md).

That package documents installation, ready-to-use provider and server factories, connection options, tracking, serialization, and the backend's limitations. Its [design notes](../packages/memoria-providers-valkey/DESIGN.md) describe keys, indexes, and cluster behavior.

## Errors

Check `error.code` rather than matching message text or relying on `instanceof` across workers. `new MemoriaError(message, code, cause?)` retains an underlying cause when supplied. Remote errors carry their code explicitly.

| Code                            | Meaning                                                                                        |
| ------------------------------- | ---------------------------------------------------------------------------------------------- |
| `MEMORIA_INVALID_OPTIONS`       | Invalid name, duration, pagination argument, or option combination.                            |
| `MEMORIA_NOT_CONNECTED`         | A lower-level connection-bearing provider was used before it was ready. Use the async factory. |
| `MEMORIA_CLOSED`                | Operation during or after closure.                                                             |
| `MEMORIA_INITIALIZATION_FAILED` | Server setup failed.                                                                           |
| `MEMORIA_CONNECT_FAILED`        | Could not connect to a server or confirm readiness before the deadline.                        |
| `MEMORIA_DISCONNECTED`          | The connection closed while in use.                                                            |
| `MEMORIA_TIMEOUT`               | No reply before the request deadline. The operation is not rolled back.                        |
| `MEMORIA_UNKNOWN_MESSAGE`       | The operation type is unsupported.                                                             |
| `MEMORIA_SERIALIZATION_FAILED`  | A wire message could not be cloned or decoded.                                                 |
| `MEMORIA_FULL`                  | A new ID would exceed in-memory capacity after expired entries were reclaimed.                 |
| `MEMORIA_CLOSE_FAILED`          | Resource cleanup failed; inspect `cause`.                                                      |

Backend-specific errors are documented by the provider package.
