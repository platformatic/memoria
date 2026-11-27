# @platformatic/memoria

A cache for Node.js with dependency-aware invalidation. Rewriting or deleting an entry removes its descendants. A child never gets a later expiration than any existing parent.

```sh
npm install @platformatic/memoria
```

Both package entry points are ESM with TypeScript declarations. Start with `Cache` for application code.

**Reference:** [Cache](#cache-api) · [Provider and Server](#provider-and-server) · [Valkey/Redis](#shared-storage-with-valkey-or-redis) · [Custom storage](#storage-contract) · [Extension hooks](#extension-hooks) · [Errors](#errors) · [Development](#development).

## Quick start

```ts
import { Cache } from '@platformatic/memoria'

const cache = new Cache({ ttl: 60_000 })
await cache.initialize()
try {
  await cache.set('user:1', { name: 'Ada' })
  await cache.set('profile:1', 'Ada', { parentIds: ['user:1'], tags: ['profiles'] })
  await cache.delete('user:1')
  console.log(await cache.get('profile:1')) // undefined
} finally {
  await cache.close()
}
```

## Cache API

`new Cache<T = unknown>(options?: CacheOptions<T>)` creates an uninitialized cache. `CacheAPI<T>` is its application-facing TypeScript interface. Choose one arrangement:

| Constructor | Where operations run | Other accepted options |
| --- | --- | --- |
| `new Cache()` | In a provider created in this thread | All `ProviderOptions<T>` below |
| `new Cache({ provider })` | In the supplied, already initialized provider | None |
| `new Cache({ messagePort })` | On the server at the other end of the `MessagePort` | `connectTimeout`, `requestTimeout` |
| `new Cache({ threadId })` | On the named server in that thread | `name`, `connectTimeout`, `requestTimeout` |

`name` defaults to `'default'`. `connectTimeout` defaults to 5000 ms; `requestTimeout` is disabled unless supplied. Both accept non-negative integer milliseconds. A timed-out request may still have changed the cache. Memoria does not discover servers, start workers, or reconnect a disconnected cache.

### Lifecycle

`Cache`, `Provider`, `Server`, and `ValkeyStorage` expose these members:

| Member | Contract |
| --- | --- |
| `id: string` | Identity of this instance for its lifetime. Two caches attached to the same provider have different IDs. |
| `initialized: boolean` | True after successful initialization, and false once closure starts. |
| `initialize(): Promise<void>` | Await before use. Concurrent calls share an attempt. A failed initialization can be retried on an open instance. |
| `close(): Promise<void>` | Rejects new operations, waits for pending work, then closes owned resources. Repeated calls share the same promise. A closed instance cannot be reopened. |

A cache closes its own provider or remote connection. It leaves a supplied provider open. A server closes client connections but not its provider. A provider initializes its storage if necessary and closes it on shutdown. Close remote caches, then the server, then the shared provider. Each instance attempts all owned cleanup steps and waits for them to settle before reporting failure; see [Errors](#errors).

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

Timestamps are Unix milliseconds. `createdAt` survives a rewrite; `updatedAt` records the last write. `null` means that deadline is absent. Names must be well-formed Unicode without `{`, `}`, or `::`. IDs, parent IDs and storage prefixes must be non-empty. Empty tags and single colons are valid.

Local in-memory values are passed by reference: mutating an object returned by `get()` changes what subsequent readers see. Remote values must support structured clone. Values written to Valkey must be supported by the configured serializer.

### Reading and changing entries

| Method | Behavior |
| --- | --- |
| `get(id, options?: GetOptions): Promise<Entry<T> \| undefined>` | Returns a fresh entry, or a stale one with `allowStale: true`. Missing and expired entries return `undefined`. |
| `set(id, value, options?: SetOptions): Promise<void>` | Creates or fully replaces an entry. A rewrite deletes its descendants; omitted parents and tags are dropped. |
| `delete(id): Promise<void>` | Removes the entry and all descendants, including children that refer to an ID with no entry of its own. Missing IDs are not errors. |
| `updateValidity(id, expiresAt: number \| null): Promise<void>` | Changes the absolute expiration without a rewrite. Does nothing for a missing entry. Leaves `updatedAt` and `staleAt` unchanged. |

`SetOptions` accepts `parentIds?: readonly string[]`, `tags?: readonly string[]`, `ttl?: number`, and `staleTtl?: number`. Parent IDs and tags are deduplicated. A self-parent is ignored; cycles and multiple parents are supported. Tags label entries for lookup and create no dependency.

`ttl` is the fresh duration; `staleTtl` is the additional stale duration. Both are non-negative integer milliseconds and fall back independently to provider defaults. `ttl: 0` requests a persistent entry. An existing parent's expiration can still shorten it. A newly created parent also bounds entries that already name it. Lowering a deadline propagates to descendants that would outlive it; raising it is capped by existing parents and never extends descendants. Expiration itself does not cascade.

### Listing and iterating

| Array method | Async iterator counterpart | Selection |
| --- | --- | --- |
| `list(options?: ListOptions)` | `listIterator(options?: IteratorOptions)` | All entries |
| `listByTags(tags: TagFilter, options?: ListOptions)` | `listByTagsIterator(tags, options?: IteratorOptions)` | Entries matching the filter |
| `children(id, options?: ChildrenOptions)` | `childrenIterator(id, options?: ChildrenIteratorOptions)` | Direct children, or all descendants with `recursive: true` |

Array methods return `Promise<ListItem<T, O>[]>`; iterators return `AsyncIterableIterator<ListItem<T, O>>`, where `O` is the options type. By default each item is an ID. With `withValues: true` it is an `Entry<T>`.

| Option | Default | Meaning |
| --- | --- | --- |
| `withValues` | `false` | Include metadata and values. |
| `expired` | `false` | Include expired entries still physically present in memory. Stale entries are already included. Valkey removes expired data itself. |
| `recursive` | `false` | Children only. Each descendant appears once in a recursive listing; the starting ID is excluded. |
| `batchSize` | `10` | Iterators only; positive integer. |
| `offset` | `0` | Iterators only; non-negative integer. |

`TagFilter` is `readonly (string | readonly string[])[]`: outer items are alternatives; tags within an inner array must all match. An empty group or filter matches nothing.

```ts
// Entries tagged "public", or tagged both "user" and "profile".
for await (const entry of cache.listByTagsIterator(['public', ['user', 'profile']], { withValues: true })) {
  console.log(entry.id, entry.updatedAt)
}
```

Results are ordered by `updatedAt`, oldest first. Recursive children are ordered within each level. Iterators fetch pages on demand without a server-side cursor. Concurrent writes can cause skipped or repeated results. A rewrite is not atomic, and concurrent modifications are not isolated.

### Events and disconnects

`subscribe(listener: CacheListener): Unsubscribe` observes cache changes, including this cache's own. `onDisconnect(listener: DisconnectListener): Unsubscribe` observes loss of a remote connection. Call the returned zero-argument function to remove that listener.

| `CacheEvent.type` | Meaning |
| --- | --- |
| `create` / `update` | A new entry was written / an existing entry was replaced. A rewrite emits `delete` for descendants but only `update` for its own ID. |
| `delete` | This entry was explicitly or recursively removed. |
| `updateValidity` | This entry's expiration actually changed. |
| `expire` | The in-memory provider physically removed an expired entry. Valkey expiration does not emit this event. |

`CacheListener` receives `{ type, id, source }`. `id` identifies the entry; `source` identifies the initiating cache, or the provider for background expiration. The caller's listeners receive an operation's events before its promise resolves. There is no global event order across caches. Listeners need not repeat invalidation.

`DisconnectListener` receives an `Error`. An unexpected disconnect rejects pending requests with `MEMORIA_DISCONNECTED` and permanently closes the remote cache. A local cache has no connection to lose.

## Provider and Server

`new Provider<T>(options?: ProviderOptions<T>)` holds one cache and applies its dependency rules. `provider.subscribe(listener: CacheListener)` returns an unsubscribe function. Use `new Cache({ provider })` to read or write from the hosting thread.

| Provider option | Default | Meaning |
| --- | --- | --- |
| `ttl` | `0` | Default fresh duration in milliseconds |
| `staleTtl` | `0` | Default additional stale duration in milliseconds |
| `maxEntries` | Unlimited | In memory, a new ID fails with `MEMORIA_FULL` if expired entries cannot free enough space. With storage, limits only the local copy; writes still reach storage. |
| `expirationResolution` | `1` ms | Granularity of in-memory cleanup; `0` also uses 1 ms. Reads enforce deadlines immediately. No cleanup timer runs with storage. |
| `storage` | None | A `Storage<T>` instance owned by this provider |

`new Server<T>({ provider, name? }: ServerOptions<T>)` exposes a provider to other threads. Initialize the provider first. `server.connect(): MessagePort` returns a fresh port attached to that server. Transfer it to a worker:

```ts
// In the host thread, with an existing Worker instance named worker:
import { Provider, Server } from '@platformatic/memoria'

const provider = new Provider()
await provider.initialize()
const server = new Server({ provider })
await server.initialize()
const port = server.connect()
worker.postMessage({ port }, [port])
```

```ts
// In the worker, after receiving the message:
import { Cache } from '@platformatic/memoria'

const cache = new Cache({ messagePort: message.port })
await cache.initialize()
try {
  await cache.set('worker:status', 'ready')
} finally {
  await cache.close()
}
```

Alternatively pass `{ threadId: hostThreadId, name: 'responses' }` when the host has initialized a server named `'responses'`. This path uses `postMessageToThread` (Node.js 22.22+ on the 22.x line or 24.6+ on the 24.x line); the explicit port path does not require that API. The server keeps its host thread alive until closed. A provider timer or idle remote cache, even with subscribers, does not keep its thread alive.

## Shared storage with Valkey or Redis

Use Valkey 9+ or Redis 8+ and install `iovalkey` in the application. The driver is an optional peer and loads only when the storage is initialized.

```ts
import { Cache } from '@platformatic/memoria'
import { ValkeyStorage } from '@platformatic/memoria/valkey'

const storage = new ValkeyStorage({
  prefix: 'responses',
  connection: { host: 'localhost', port: 6379 }
})
const cache = new Cache({ storage })
await cache.initialize()
```

Use the same prefix for providers that share entries. For a cluster, pass `nodes: [{ host, port }]` and optional `cluster` settings instead of a single endpoint. `connection` accepts `iovalkey` connection options (including authentication and TLS). Call `cache.close()` to close the connections owned by its storage.

Pub/sub propagates Memoria changes. `tracking: 'auto'` also enables broadcast invalidations for external changes if supported; `'native'` requires tracking, and `'pubsub'` skips it. Each cluster primary needs a subscription connection for node-local tracking. `serializer` can supply `serialize(value): Buffer` and `deserialize(bytes)` instead of the default V8 codec.

`new ValkeyStorage<T>(options: ValkeyStorageOptions<T>)` implements the [storage contract](#storage-contract). Each provider needs its own instance, even when several instances share a backend.

| Option | Type | Meaning |
| --- | --- | --- |
| `prefix` | `string`, required | Namespace for this cache's keys and event channel. Follows entry ID naming rules. |
| `connection` | `RedisOptions` from `iovalkey` | Standalone connection settings, or base settings for cluster nodes. Omit to use driver defaults. |
| `nodes` | `ClusterNode[]` | A non-empty seed list selects cluster mode. |
| `cluster` | `ClusterOptions` | Driver cluster settings; requires `nodes`. Use `prefix` rather than a driver `keyPrefix`. |
| `tracking` | `'auto'`, `'native'`, or `'pubsub'` | Default `'auto'`. Classic event publication remains active in all modes. |
| `serializer` | `ValkeySerializer<T>` | Synchronous binary codec: `serialize(value: T): Buffer` and `deserialize(bytes: Buffer): T`. Metadata-only reads bypass it. |

There are two connections in standalone mode: commands and subscriptions. In cluster mode the driver manages command connections and the storage subscribes on each primary. Native tracking uses `CLIENT TRACKING ON BCAST` for entry keys. A signal from Valkey discards a local copy without generating a cache event or deleting descendants. This handles out-of-band writes, deletion, expiration and eviction, but only after the signal arrives. In pub/sub-only mode an external change may go unnoticed. On subscription loss and recovery the storage invalidates the local copy because publications may have been missed.

The v2 layout stores names literally. With prefix `responses`, entry `user:1` and tag `profiles`, the four key forms are:

```text
responses:v2:entries
responses:v2:entry::{user:1}
responses:v2:entry:children::{user:1}
responses:v2:tag::profiles
```

The entry and its children index share a cluster slot. The entry key expires as a whole; each index field expires with its referenced entry. For writes and validity updates, the entry's hash and TTL commands are pipelined together; index updates run concurrently and are routed independently. This is not a single transaction. V2 neither migrates nor deletes V1 keys.

## Storage contract

Applications normally call `Cache`; implement `Storage<T>` to supply another backend. The provider decides how to traverse dependencies and bound expirations. A storage operation works on **one entry** or **one page**. With storage, the provider reads from its local copy first but always lists from the backend.

| Member | Responsibility |
| --- | --- |
| `initialized: boolean`, `initialize(): Promise<void>`, `close(): Promise<void>` | Manage backend resources. The provider registers its listener before initialization. |
| `subscribe(listener: StorageListener): void` | Register the callback for changes from other storage instances and local-copy invalidations. Unlike `Cache.subscribe`, returns no unsubscribe function. |
| `get(id, options?: StorageGetOptions): Promise<Entry<T> \| undefined>` | Read one entry. `withValue` defaults to false: return metadata without loading the value. Only rely on `value` when requested. |
| `set(entry: Entry<T>): Promise<void>` | Store the complete entry and its index references. The provider handles replacement and computes deadlines. |
| `delete(id): Promise<void>` | Remove one entry and its references. A missing entry is a no-op. |
| `updateValidity(id, expiresAt: number \| null): Promise<void>` | Update the entry and index expirations, without changing `updatedAt`. Ignore a missing entry. |
| `list(options: StorageListOptions)` | Return one page ordered by `updatedAt`. |
| `listByTags(tags: TagFilter, options: StorageListOptions)` | Return one matching page. |
| `children(id, options: StorageListOptions)` | Return one page of **direct** children, also for a parent with no entry. |
| `publish(event: CacheEvent): Promise<void>` | Forward this provider's changes to other providers sharing the namespace. Do not echo received changes back to their origin. |

All three list methods return `Promise<(string | Entry<T>)[]>`. `StorageListOptions` requires `offset` and `limit` and optionally accepts `withValues`. `StorageListener` receives a `StorageEvent`: either `{ type: 'create' | 'update' | 'delete' | 'updateValidity', id, source }` from another provider, or `{ type: 'invalidate', id: string | null }`. An invalidation with `null` discards the whole local copy; it does not notify application listeners.

## Extension hooks

Subclass `Provider` for cache behavior and `Cache` for application-facing methods. The exported symbols are extension points. Import the symbol itself; a new `Symbol()` with the same description is a different key. A custom request reaches the same provider handler locally and over a server.

```ts
import { Cache, Provider, kCreateProvider, kHandle, kRequest, type Request } from '@platformatic/memoria'

class InspectProvider extends Provider {
  override async [kHandle] (message: Request, peer: string): Promise<unknown> {
    if (message.type === 'inspect.provider-id') {
      return this.id
    }
    return super[kHandle](message, peer)
  }
}

class InspectCache extends Cache {
  override [kCreateProvider] (options: ConstructorParameters<typeof Provider>[0]) {
    return new InspectProvider(options)
  }

  providerId () {
    return this[kRequest]<string>('inspect.provider-id')
  }
}
```

For a remote `InspectCache`, give the server an `InspectProvider` explicitly. `kCreateProvider` runs only when a cache creates its own provider.

### Lifecycle, cache and transport hooks

| Hook | Owner and contract |
| --- | --- |
| `kInitialize()`, `kClose()` | Lifecycle work returning `Promise<void>`. Use the public lifecycle methods to invoke it; call `super` when extending existing resource management. |
| `kCreateProvider(options)` | `Cache`: construct its owned provider. |
| `kRequest<R>(type, payload?)` | `Cache`: dispatch locally or send to the server; returns `Promise<R>`. |
| `kIterate(type, payload, options?)` | `Cache`: page a listing request as an async iterator. |
| `kOnMessage(connection, raw)`, `kOnClose(connection)` | `Cache`: process remote replies/events or a closed port. `CacheConnection` contains `port`, the `ready` promise and its resolvers, and `connected`. |
| `kAttach(raw)` | `Server`: accept a matching connect request, attach its port and send readiness. |
| `kSerialize(message)`, `kDeserialize(raw)` | `Cache` and `Server`: customize the wire representation. Serialization returns `SerializedMessage` (`message`, optional `transferList`); deserialization returns `Message<T>`. Not called for local operations. |

`Request<T>` has `type` and optional `key`, `value`, `options`, `tags`, `expiresAt`. `Message<T>` extends it with optional `id` (request correlation), `source`, `result`, `error`, `code` and `event`. On a remote call the client supplies `source`; the server passes it to the provider as `peer`.

### Provider hooks

| Hook | Responsibility |
| --- | --- |
| `kDispatch(message, peer)`, `kHandle(message, peer)` | Track the request for shutdown, then dispatch by type. Override `kHandle` for custom operations and delegate other types to `super`. |
| `kGet(id, options)`, `kSet(id, value, options, source?)`, `kDelete(id, context)` | Apply cache read, replacement and recursive deletion rules. A deletion override sees each visited entry. |
| `kList(options)`, `kListByTags(tags, options)`, `kChildren(id, options, context)` | Select an ordered page; `kChildren` handles recursive traversal. |
| `kCreateTraversal(target, reason, source)` | Create a `TraversalContext`: `target`, shared `visited: Set<string>`, `reason` (`delete`, `replace`, `expire`, `limit`, `children`) and optional `source`. Pass the same context through nested calls to avoid revisiting cycles. |
| `kLimitValidity(id, expiresAt, context)`, `kExtendValidity(id, requested, source?)` | Lower deadlines through descendants, or raise one deadline subject to its parents. Neither moves a deadline in the opposite direction. |
| `kBound(parents, requested)`, `kApplyValidity(entry, expiresAt, source)` | Compute the parent bound; apply a changed deadline and publish its event. |
| `kRead(id, withValue?)`, `kWrite(entry)` | Access underlying metadata/value or write the entry and indexes. These are lower-level than `kGet` and `kSet`. |
| `kRunStorageOperation(operation)` | Invoke a backend operation and translate backend failures. |
| `kRemember(entry)`, `kForget(entry)` | Keep a local copy within capacity, or remove local data and associated bookkeeping. |
| `kIndexEntry(index, keys, id, add)`, `kDirectChildren(id)`, `kPage(ids, options)` | Maintain parent/tag membership, find immediate child IDs, or order and page in-memory matches. |
| `kIsExpired(entry, now)`, `kSchedule()`, `kSweep(limit)` | Check the deadline, schedule the next cleanup, or remove a bounded batch of expired entries. |
| `kPublish(event)`, `kReceive(event)` | Deliver a locally generated change, or process an incoming storage notification without republishing it. |

### Valkey hooks

Import these symbols from `@platformatic/memoria/valkey`.

| Hook | Responsibility |
| --- | --- |
| `kEntryKey(id)`, `kTagKey(tag)`, `kIndexKeys(entry)` | Build an entry key, tag key or list of index keys. |
| `kWriteIndexes(client, entry, at)` | Issue independently routed index operations for this deadline. |
| `kExecPipeline(pipeline)` | Execute the pipeline and surface errors in individual command replies. |
| `kRunCommand(operation)` | Run an operation with the storage client under lifecycle and error handling. |
| `kReadEntry(id, withValue?)` | Read the entry hash and deserialize the value only when requested. |
| `kListIndexes(groups, options)` | Combine index groups, order results, remove orphan references and return the requested page. |

## Errors

Check `error.code` rather than matching message text or relying on `instanceof` across workers. `new MemoriaError(code, cause?, detail?)` retains an underlying cause when supplied. Remote errors carry their code explicitly.

| Code | Meaning |
| --- | --- |
| `MEMORIA_INVALID_OPTIONS` | Invalid name, duration, pagination argument or constructor option combination. |
| `MEMORIA_NOT_INITIALIZED` | Operation before initialization, or an uninitialized supplied provider. |
| `MEMORIA_CLOSED` | Operation during or after closure, including an attempt to reopen the instance. |
| `MEMORIA_INITIALIZATION_FAILED` | Initialization failed without a more specific Memoria error. |
| `MEMORIA_CONNECT_FAILED` | Could not connect to a server or receive readiness before the connection deadline. |
| `MEMORIA_DISCONNECTED` | The connection closed while in use. |
| `MEMORIA_TIMEOUT` | No reply before the request deadline. The operation is not rolled back. |
| `MEMORIA_UNKNOWN_MESSAGE` | No provider handler for the request type. |
| `MEMORIA_SERIALIZATION_FAILED` | A wire message or stored value could not be encoded, cloned or decoded. |
| `MEMORIA_FULL` | A new ID would exceed in-memory capacity after expired entries were reclaimed. |
| `MEMORIA_STORAGE_ERROR` | A backend operation failed. |
| `MEMORIA_MISSING_DEPENDENCY` | The optional storage driver could not be loaded because it is missing. |
| `MEMORIA_CLOSE_FAILED` | One cleanup failure is preserved directly as `cause`. For multiple failures, `cause` is an `AggregateError` whose `errors` contains the original failures in cleanup order. |

## Development

Run `docker compose up -d --wait`, then `npm test`. Both `npm test` and `npm run test:coverage` require a standalone server and a cluster. Compose starts Valkey 9 on `127.0.0.1:6379` and three cluster primaries on ports `7001`–`7003`. Stop them with `docker compose down`.

To use other test instances, set `MEMORIA_TEST_SERVER` and `MEMORIA_TEST_CLUSTER` to endpoint URLs (defaults: `redis://127.0.0.1:6379` and `redis://127.0.0.1:7001`). The standalone suite creates a temporary ACL user and disconnects its own named subscribers. Coverage is reported in the terminal and in `coverage/index.html`.

See [DESIGN.md](https://github.com/platformatic/memoria/blob/main/DESIGN.md) for the API, extension hooks and lifecycle guarantees.
