# @platformatic/memoria

A cache for Node.js with dependency-aware invalidation. Rewriting or deleting an entry removes its descendants. A child never gets a later expiration than any existing parent.

```sh
pnpm add @platformatic/memoria
```

Both packages are ESM with TypeScript declarations. Start with `Cache` for application code; install `@platformatic/memoria-providers-valkey` only if you use Valkey.

**Reference:** [Cache](#cache-api) · [Provider and Server](#provider-and-server) · [Valkey/Redis](#shared-storage-with-valkey-or-redis) · [Extension hooks](#extension-hooks) · [Errors](#errors) · [Development](#development).

## Quick start

```ts
import { Cache } from '@platformatic/memoria'

const cache = new Cache({ ttl: 60_000 })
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

`new Cache<T = unknown>(options?: CacheOptions<T>)` creates a cache. A local cache is connected immediately; a remote cache needs `connect()`. `CacheAPI<T>` is its application-facing TypeScript interface. Choose one arrangement:

| Constructor | Where operations run | Other accepted options |
| --- | --- | --- |
| `new Cache()` | In a provider created in this thread | All `ProviderOptions` below |
| `new Cache({ provider })` | In the supplied provider | None |
| `new Cache({ messagePort })` | On the server at the other end of the `MessagePort` | `connectTimeout`, `requestTimeout` |
| `new Cache({ threadId })` | On the named server in that thread | `name`, `connectTimeout`, `requestTimeout` |

`name` defaults to `'default'`. `connectTimeout` defaults to 5000 ms; `requestTimeout` is disabled unless supplied. Both accept non-negative integer milliseconds. A timed-out request may still have changed the cache. Memoria does not discover servers, start workers, or reconnect a disconnected cache.

### Lifecycle

`Cache`, `Provider`, and `Server` expose these members:

| Member | Contract |
| --- | --- |
| `id: string` | Identity of this instance for its lifetime. Two caches attached to the same provider have different IDs. |
| `status` | The current lifecycle state. A local cache is `connected` and an in-memory provider is `ready` at construction. |
| `connect()` / `start()` | Await `connect()` on a remote cache or a `ValkeyProvider`, and `start()` on a server. Concurrent calls share an attempt. |
| `close(): Promise<void>` | Rejects new operations, waits for pending work, then closes owned resources. Repeated calls share the same promise. A closed instance cannot be reopened. |

A cache or server closes any provider it created and leaves a supplied provider open. Close remote caches, then the server, then any shared provider you supplied. `ValkeyProvider.close()` waits for accepted requests before disconnecting from Valkey.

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

### Events

`subscribe(listener: CacheListener): Unsubscribe` observes cache changes, including this cache's own. Call the returned zero-argument function to unsubscribe.

| `CacheEvent.type` | Meaning |
| --- | --- |
| `create` / `update` | A new entry was written / an existing entry was replaced. A rewrite emits `delete` for descendants but only `update` for its own ID. |
| `delete` | This entry was explicitly or recursively removed. |
| `updateValidity` | This entry's expiration actually changed. |
| `expire` | The in-memory provider physically removed an expired entry. Valkey expiration does not emit this event. |

`CacheListener` receives `{ type, id, source }`. `id` identifies the entry; `source` identifies the initiating cache, or the provider for background expiration. The caller's listeners receive an operation's events before its promise resolves. There is no global event order across caches. Listeners need not repeat invalidation.

`connect()` resolves when the remote peer confirms readiness and `cache.status` is `connected`. `onClose(listener)` returns an unsubscribe function. The listener runs when `cache.status` is `closed` and receives `undefined` on a successful voluntary close or an `Error` if the transport was lost or cleanup failed.

An unexpected disconnect rejects pending requests with `MEMORIA_DISCONNECTED` and permanently closes the remote cache. A failed handshake rejects `connect()`.

## Provider and Server

`new Provider<T>(options?: ProviderOptions)` holds one cache and applies its dependency rules. `provider.subscribe(listener: CacheListener)` returns an unsubscribe function. Use `new Cache({ provider })` to read or write from the hosting thread.

| Provider option | Default | Meaning |
| --- | --- | --- |
| `ttl` | `0` | Default fresh duration in milliseconds |
| `staleTtl` | `0` | Default additional stale duration in milliseconds |
| `maxEntries` | Unlimited | In memory, a new ID fails with `MEMORIA_FULL` if expired entries cannot free enough space. For Valkey, this limits only local copies. |
| `expirationResolution` | `1` ms | Granularity of in-memory cleanup; `0` also uses 1 ms. Valkey handles its own expiration. |

`new Server<T>(options?: ServerOptions<T>)` exposes a provider to other threads. It creates an in-memory provider by default. Pass `{ provider }` to share an existing ready provider. Start the server in the hosting thread:

```ts
// In the host thread:
import { Server } from '@platformatic/memoria'

const server = new Server()
await server.start()
```

```ts
// In a connecting thread, with the ID of the hosting thread:
import { Cache } from '@platformatic/memoria'

const cache = new Cache({ threadId: hostThreadId })
await cache.connect()
try {
  await cache.set('worker:status', 'ready')
} finally {
  await cache.close()
}
```

Pass `name: 'responses'` on both sides to use a named server. The thread-ID path uses `postMessageToThread` (Node.js 22.22+ on the 22.x line or 24.6+ on the 24.x line). The server keeps its host thread alive until closed. A provider timer or idle remote cache, even with subscribers, does not keep its thread alive.

## Shared storage with Valkey or Redis

Use Valkey 9+ or Redis 8+ and install the provider package. It includes the `iovalkey` driver and loads it when `connect()` runs. Call `await provider.connect()` before using the cache or starting a server with that provider. Until the connection and subscriptions are ready, operations fail with `MEMORIA_NOT_INITIALIZED`.

```sh
pnpm add @platformatic/memoria @platformatic/memoria-providers-valkey
```

```ts
import { Cache } from '@platformatic/memoria'
import { ValkeyProvider } from '@platformatic/memoria-providers-valkey'

const provider = new ValkeyProvider({
  prefix: 'responses',
  connection: { host: 'localhost', port: 6379 }
})
await provider.connect()
const cache = new Cache({ provider })
```

Use the same prefix for providers that share entries. For a cluster, pass `nodes: [{ host, port }]` and optional `cluster` settings instead of a single endpoint. `connection` accepts `iovalkey` connection options (including authentication and TLS). Close the cache first, then call `provider.close()` to release the Valkey connections.

Pub/sub propagates Memoria changes. `tracking: 'auto'` also enables broadcast invalidations for external changes if supported; `'native'` requires tracking, and `'pubsub'` skips it. Each cluster primary needs a subscription connection for node-local tracking. `serializer` can supply `serialize(value): Buffer` and `deserialize(bytes)` instead of the default V8 codec.

`ValkeyProvider` extends `Provider` and can also be passed to `Server`. The `ttl` and `staleTtl` options set the default lifetimes; `maxEntries` limits the in-process copy without limiting entries in Valkey.

| Option | Type | Meaning |
| --- | --- | --- |
| `prefix` | `string`, required | Namespace for this cache's keys and event channel. Follows entry ID naming rules. |
| `connection` | `RedisOptions` from `iovalkey` | Standalone connection settings, or base settings for cluster nodes. Omit to use driver defaults. |
| `nodes` | `ClusterNode[]` | A non-empty seed list selects cluster mode. |
| `cluster` | `ClusterOptions` | Driver cluster settings; requires `nodes`. Use `prefix` rather than a driver `keyPrefix`. |
| `tracking` | `'auto'`, `'native'`, or `'pubsub'` | Default `'auto'`. Classic event publication remains active in all modes. |
| `serializer` | `ValkeySerializer<T>` | Synchronous binary codec: `serialize(value: T): Buffer` and `deserialize(bytes: Buffer): T`. Metadata-only reads bypass it. |

There are two connections in standalone mode: commands and subscriptions. In cluster mode the driver manages command connections and the provider subscribes on each primary. Native tracking uses `CLIENT TRACKING ON BCAST` for entry keys. A signal from Valkey discards a local copy without generating a cache event or deleting descendants. This handles out-of-band writes, deletion, expiration and eviction, but only after the signal arrives. In pub/sub-only mode an external change may go unnoticed. On subscription loss and recovery the provider invalidates the local copy because publications may have been missed.

The v2 layout stores names literally. With prefix `responses`, entry `user:1` and tag `profiles`, the four key forms are:

```text
responses:v2:entries
responses:v2:entry::{user:1}
responses:v2:entry:children::{user:1}
responses:v2:tag::profiles
```

The entry and its children index share a cluster slot. The entry key expires as a whole; each index field expires with its referenced entry. For writes and validity updates, the entry's hash and TTL commands are pipelined together; index updates run concurrently and are routed independently. This is not a single transaction. V2 neither migrates nor deletes V1 keys.

## Extension hooks

Subclass `Provider` for cache behavior and `Cache` for application-facing methods. Extension hooks are named TypeScript `protected` methods. A custom request reaches the same provider handler locally and over a server.

```ts
import { Cache, Provider, type Request } from '@platformatic/memoria'

class InspectProvider extends Provider {
  protected override async handle (message: Request, peer: string): Promise<unknown> {
    if (message.type === 'inspect.provider-id') {
      return this.id
    }
    return super.handle(message, peer)
  }
}

class InspectCache extends Cache {
  providerId (): Promise<string> {
    return this.request<string>('inspect.provider-id')
  }
}

const provider = new InspectProvider()
const cache = new InspectCache({ provider })
```

For a remote `InspectCache`, give the server the `InspectProvider` instead.

### Lifecycle, cache and transport hooks

| Hook | Owner and contract |
| --- | --- |
| `closeResources()` | Cleanup work returning `Promise<void>`. Call it through `close()` and call `super` when extending resource management. |
| `request<R>(type, payload?)` | `Cache`: dispatch locally or send to the server; returns `Promise<R>`. |
| `iterate(type, payload, options?)` | `Cache`: page a listing request as an async iterator. |
| `handleMessage(connection, raw)`, `onPortClose(connection)` | `Cache`: process remote replies/events or a closed port. `Connection` contains `port`, the `ready` promise and its resolvers, and `connected`. |
| `handleConnection(raw)`, `handleMessage(port, raw)` | `Server`: accept a matching connection request and send readiness, or handle a message on an attached port. |
| `serialize(message)`, `deserialize(raw)` | `Cache` and `Server`: customize the wire representation. Serialization returns `SerializedMessage` (`message`, optional `transferList`); deserialization returns `Message<T>`. Not called for local operations. |

`Request<T>` has `type` and optional `key`, `value`, `options`, `tags`, `expiresAt`. `Message<T>` extends it with optional `id` (request correlation), `source`, `result`, `error`, `code` and `event`. On a remote call the client supplies `source`; the server passes it to the provider as `peer`.

### Provider hooks

| Hook | Responsibility |
| --- | --- |
| `run(operation)`, `handle(message, peer)` | Track the request for shutdown, then dispatch by type. Override `handle` for custom operations and delegate other types to `super`. |
| `get(id, options)`, `set(id, value, options, source?)`, `delete(id, context)` | Apply cache read, replacement and recursive deletion rules. A deletion override sees each visited entry. |
| `list(options)`, `listByTags(tags, options)`, `children(id, options, context)` | Select an ordered page; `children` handles recursive traversal. |
| `createTraversal(target, reason, source)` | Create a `TraversalContext`: `target`, shared `visited: Set<string>`, `reason` (`delete`, `replace`, `expire`, `limit`, `children`) and optional `source`. Pass the same context through nested calls to avoid revisiting cycles. |
| `limitValidity(id, expiresAt, context)`, `extendValidity(id, requested, source?)` | Lower deadlines through descendants, or raise one deadline subject to its parents. Neither moves a deadline in the opposite direction. |
| `bound(parents, requested)`, `applyValidity(entry, expiresAt, source)` | Compute the parent bound; apply a changed deadline and publish its event. |
| `read(id, withValue?)`, `write(entry)` | Access underlying metadata/value or write the entry and indexes. These are lower-level than `get` and `set`. |
| `forget(entry)` | Remove local data and associated bookkeeping. |
| `indexEntry(index, keys, id, add)`, `directChildren(id)`, `page(ids, options)` | Maintain parent/tag membership, find immediate child IDs, or order and page in-memory matches. |
| `isExpired(entry, now)`, `schedule()`, `sweep(limit)` | Check the deadline, schedule the next cleanup, or remove a bounded batch of expired entries. |
| `publish(event)` | Deliver a locally generated change. |

### Valkey hooks

Subclass `ValkeyProvider` from `@platformatic/memoria-providers-valkey` to override these methods.

| Hook | Responsibility |
| --- | --- |
| `entryKey(id)`, `tagKey(tag)`, `indexKeys(entry)` | Build an entry key, tag key or list of index keys. |
| `writeIndexes(client, entry, at)` | Issue independently routed index operations for this deadline. |
| `execPipeline(pipeline)` | Execute the pipeline and surface errors in individual command replies. |
| `createClient()` | Open the Valkey client and its subscription connections. Called by `connect()`. |
| `readEntry(id, withValue?)` | Read the entry hash and deserialize the value only when requested. |
| `listIndexes(groups, options)` | Combine index groups, order results, remove orphan references and return the requested page. |

## Errors

Check `error.code` rather than matching message text or relying on `instanceof` across workers. `new MemoriaError(message, code, cause?)` uses the supplied message verbatim and retains an underlying cause when supplied. Remote errors carry their code explicitly.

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

This repository uses pnpm workspaces. Run `pnpm install` and `pnpm build` from the root. Each package builds into its own `dist` directory.

Run `docker compose up -d --wait`, then `pnpm test` or `pnpm test:coverage`. The Valkey integration tests require a standalone server and a cluster. Compose starts Valkey 9 on `127.0.0.1:6379` and three cluster primaries on ports `7001`–`7003`. Stop them with `docker compose down`.

To use other test instances, set `MEMORIA_TEST_SERVER` and `MEMORIA_TEST_CLUSTER` to endpoint URLs (defaults: `redis://127.0.0.1:6379` and `redis://127.0.0.1:7001`). The standalone suite creates a temporary ACL user and disconnects its own named subscribers. Coverage is reported in the terminal and in `coverage/index.html`.

See [DESIGN.md](https://github.com/platformatic/memoria/blob/main/DESIGN.md) for the API, extension hooks and lifecycle guarantees.
