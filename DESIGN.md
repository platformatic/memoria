# Memoria design

Memoria is a generic hierarchical cache. Each caller-supplied identifier identifies one value. Entries can have multiple parents and arbitrary tags.

A cache is held in memory by one `Server`. Any number of `Client` instances, on the same thread or on other threads of the process, access it through message ports. The Server owns the only copy of the data and runs every policy decision; Clients forward operations and receive results.

This document defines the in-memory design and the common contract. A Server can optionally be given a Storage that shares the cache with other processes; the only one defined so far is described in [the Valkey design](DESIGN-VALKEY.md).

## Guarantees

Memoria is a cache, and every operation is best-effort. It makes no strong guarantees, and applications must not rely on it as a source of truth.

- **No durability.** Without a Storage, data lives only in the Server's memory and is lost when the Server closes or its thread exits. A Storage outlives the Server, but it is still a cache and can lose or evict data.
- **No transactions.** Multi-step operations such as replacement and recursive deletion are not atomic. Other operations can interleave with them and observe intermediate states.
- **No isolation between concurrent operations.** The last write applied by the Server wins, and a concurrent deletion can remove a newly written entry.
- **No snapshots.** Enumeration is ordered by update time, but it can omit or duplicate entries while the cache changes.
- **No exact timing.** Physical removal of expired entries and their events happen some time after the expiration instant, not at it.
- **No global ordering of notifications.** Different Clients can observe the same events at different times.
- **No exactly-once notifications across processes.** With a Storage, events originating in another process can be lost or delivered more than once.

The sections below state the few properties that do hold, such as reads never returning an entry past its expiration and events preceding the response to their mutation on the same port. Anything not stated explicitly is not guaranteed.

## Data model

```ts
export interface Entry<T = unknown> {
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

- Identifiers are caller-supplied keys identifying individual entries.
- Parent identifiers refer to entries in the same cache. Parents may be declared before they exist.
- Multiple parents are allowed. Deleting any parent recursively deletes a shared child, even when other parents remain.
- An entry never expires after any of its existing parents: a parent bounds the expiration of its descendants.
- Tags express membership and support queries. They do not create dependencies by themselves.
- Parent identifiers and tags have set semantics: duplicates have no additional meaning.
- Timestamps are Unix milliseconds. Persistent entries have `staleAt` and `expiresAt` set to `null`.
- `createdAt` is the time of the first write and survives replacement. `updatedAt` is the time of the latest write and defines enumeration order.
- Values cross a message port, so they must be supported by the structured clone algorithm. Values are always copied: a caller never shares a reference with the cache.

Specialized classes can build additional policies using identifiers, relationships, tags, and protected operations.

## Topology

```ts
// On the thread chosen by the application.
const server = new Server({ name: 'responses', ttl: 60_000 })
await server.initialize()

// On any thread of the process, including the Server's own thread.
const client = new Client({ name: 'responses', serverThreadId: 0 })
await client.initialize()

await client.set('a', value, { tags: ['x'] })
```

- A `Server` holds exactly one cache. Applications needing several caches create several Servers, on the same thread or on different ones, and distinguish them by `name`.
- Memoria never creates threads. The application instantiates the Server on the thread it wants.
- Connections form a star: each Client has one dedicated `MessageChannel` to its Server. Clients never communicate with each other.
- There is no separate in-thread implementation. A Client on the Server's thread uses the same channel, with both ports living on that thread. Behavior, copying semantics, and extension points are identical in both arrangements.
- Expiration and dependency cascades run only in the Server.

```ts
export interface ServerOptions {
  name?: string
  ttl?: number
  staleTtl?: number
  maxEntries?: number
  expirationResolution?: number
  storage?: Storage
}

export interface ClientOptions {
  name?: string
  serverThreadId?: number
  port?: MessagePort
  connectTimeout?: number
  requestTimeout?: number
}
```

`name` defaults to `'default'`. `serverThreadId` defaults to `0`, the main thread.

### Connection establishment

The Client opens the connection. During `client.initialize()` it creates a `MessageChannel` and sends one port to the Server's thread with `postMessageToThread()`, inside a connect message carrying the cache name and the Client identity. An initialized Server listens for the process `workerMessage` event, accepts connect messages matching its name, and ignores the others. When the destination is the current thread, the message is delivered locally.

The Server answers on the received port with its own identity, completing the handshake. The handshake also detects a port that is not attached to a Server.

A Client may start before its Server is ready. `client.initialize()` retries the connection until `connectTimeout` elapses, then fails with `MEMORIA_CONNECT_FAILED`.

Applications that manage ports themselves can call `server.connect()`, which returns a `MessagePort`, deliver it by any means, and pass it as the `port` option. The same handshake runs on that port; `name` and `serverThreadId` are then unused.

This mechanism requires Node.js `>= 22.22.0 || >= 24.6.0`.

### Message protocol

Every message is a plain object with a namespaced `type`. Requests carry an `id` that correlates them with their response.

```ts
{ type: 'plt.memoria.get', id: 42, ...payload }     // Request.
{ type: 'plt.memoria.response', id: 42, result }    // Successful response.
{ type: 'plt.memoria.error', id: 42, error }        // Failed response.
{ type: 'plt.memoria.event', event }                // Notification, without id.
```

Both classes are extensible through symbol-named methods:

| Method | Side | Purpose |
| --- | --- | --- |
| `[kSerialize](message)` | Both | Returns `{ message, transferList }` before a message is posted |
| `[kDeserialize](message)` | Both | Applied to every received message |
| `[kRequest](type, payload)` | Client | Sends a request and resolves with its result |
| `[kHandle](message, peer)` | Server | Dispatches a request by type and returns its result |

A custom operation is an additional message type agreed on by a Client subclass and a Server subclass:

```ts
class ResponseClient extends Client {
  findVariant (request) {
    return this[kRequest]('response-cache.find-variant', { request })
  }
}

class ResponseServer extends Server {
  [kHandle] (message, peer) {
    if (message.type === 'response-cache.find-variant') {
      return this.#findVariant(message.request)
    }

    return super[kHandle](message, peer)
  }
}
```

A request with an unknown type fails with `MEMORIA_UNKNOWN_MESSAGE`.

Structured cloning preserves an error's name, message, stack, and cause, but not additional properties. Error messages therefore carry the stable code explicitly, and the Client rebuilds an error exposing the same code.

## Client interface

The following TypeScript declarations describe the contract implemented by `Client`.

```ts
export type TagFilter = readonly (string | readonly string[])[]

export interface GetOptions {
  allowStale?: boolean
}

export interface SetOptions {
  parentIds?: readonly string[]
  tags?: readonly string[]
  ttl?: number
  staleTtl?: number
}

export interface ListOptions {
  withValues?: boolean
  expired?: boolean
}

export interface ChildrenOptions extends ListOptions {
  recursive?: boolean
}

export interface IteratorOptions extends ListOptions {
  batchSize?: number
  offset?: number
}

export interface ChildrenIteratorOptions extends IteratorOptions {
  recursive?: boolean
}

export type ListItem<T, O extends ListOptions> =
  O extends { withValues: true } ? Entry<T> :
  O extends { withValues?: false } ? string : string | Entry<T>

export interface CacheAPI<T = unknown> {
  readonly id: string
  readonly initialized: boolean

  initialize(): Promise<void>
  close(): Promise<void>

  get(id: string, options?: GetOptions): Promise<Entry<T> | undefined>
  set(id: string, value: T, options?: SetOptions): Promise<void>
  delete(id: string): Promise<void>

  list<O extends ListOptions = {}>(options?: O): Promise<ListItem<T, O>[]>
  listByTags<O extends ListOptions = {}>(
    tags: TagFilter, options?: O
  ): Promise<ListItem<T, O>[]>
  children<O extends ChildrenOptions = {}>(
    id: string, options?: O
  ): Promise<ListItem<T, O>[]>

  listIterator<O extends IteratorOptions = {}>(
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>>
  listByTagsIterator<O extends IteratorOptions = {}>(
    tags: TagFilter, options?: O
  ): AsyncIterableIterator<ListItem<T, O>>
  childrenIterator<O extends ChildrenIteratorOptions = {}>(
    id: string, options?: O
  ): AsyncIterableIterator<ListItem<T, O>>

  subscribe(listener: CacheListener): Unsubscribe
  onDisconnect(listener: DisconnectListener): Unsubscribe
}
```

All operations are asynchronous in every arrangement; there are no synchronous variants.

### Reads and enumeration

`get()` returns the value and metadata, or `undefined` when the entry is missing, expired, or stale without `allowStale: true`.

`list()`, `listByTags()`, and `children()` return identifiers by default. With `withValues: true`, they return complete entries. Enumeration includes fresh and stale entries; `expired: true` also includes expired entries that have not been removed yet. Each of these methods is a single request with a single response.

`children()` returns direct children by default. `recursive: true` traverses all descendants, deduplicating identifiers and excluding the starting identifier.

Tag filters select the union of outer terms and the intersection within each nested group:

```ts
client.listByTags(['a', 'b'])     // Entries with a or b.
client.listByTags([['a', 'b']])   // Entries with both a and b.
```

An empty filter selects nothing; empty inner groups also select nothing.

Iterators default to `batchSize: 10` and `offset: 0`. Iteration is stateless: the Client requests one batch at a time, each request carrying its offset and batch size, and the Server keeps no cursor between batches. Nothing needs to be released when an iteration is abandoned or its Client disappears. Each batch restarts the traversal and skips the offset, so a complete iteration costs more than a single listing.

Enumeration returns entries by ascending `updatedAt`, from the least recently written to the most recently written. This holds for `list()`, `listByTags()`, direct `children()`, and their iterators. Recursive `children()` follows traversal order: each level is ordered by `updatedAt`, but the complete result is not globally sorted.

Listing remains a debugging-oriented, best-effort operation: there is no snapshot, and concurrent changes can cause omissions or duplicates. A replaced entry moves to the end of the order. Recursive traversal still tracks visited identifiers to terminate safely.

### Writes

`set()` replaces an entry completely. Omitted tags and parents become empty arrays. Omitted `ttl` uses the Server default; `staleTtl` uses the configured default, or zero. Without a configured time to live, entries are persistent.

For an existing entry, the default sequence is:

1. Read the previous metadata, retaining its `createdAt`.
2. Invoke the protected deletion path, which deletes the previous entry and all its descendants.
3. Await deletion and the identified dependent cascade.
4. Bound the new expiration by the entry's existing parents.
5. Write the replacement value, metadata, and indexes.
6. Emit `upsert` after the write completes.

Replacement always deletes descendants; there is no way to replace an entry while keeping its children. Applications that need to change data without invalidating dependents keep that data in a separate entry and use the parent only as a grouping node. A parent does not even need to be written: children can declare it, and deleting its identifier still deletes them.

First writes do not delete or cascade. Updates retain `createdAt`; new entries receive the current timestamp. Every write sets `updatedAt` to the current timestamp.

Protected operations may be asynchronous, so replacement is not atomic. Readers may observe a miss between deletion and publication. Concurrent operations are best-effort: the last write applied by the Server wins among writes, and concurrent deletion can remove a newly written entry.

### Capacity

`maxEntries` optionally bounds the number of stored entries. It is unlimited by default, and the application is responsible for estimating the memory its entries require.

The following applies without a Storage; with one, `maxEntries` bounds only the local copy, as described in the Storage section.

There is no eviction. When the cache is full, `set()` for a new identifier fails with `MEMORIA_FULL`. Before rejecting, the Server removes entries that have already expired but have not been cleaned up yet. Replacing an existing entry is always allowed, since it does not increase the count. Parents that are declared but absent do not count as entries.

### Deletion and dependencies

`delete()` is always recursive. It deletes the target and all reachable descendants, cleaning parent and tag references. There is no non-recursive deletion: a child surviving its deleted parent is exactly the stale data that dependencies exist to prevent.

An absent target is not an error. Deletion can still traverse children of an absent parent. Every traversal shares a visited-identifier set, tolerating cycles and multiple paths to the same entry.

There is no separate invalidation operation: deletion is the invalidation path. Explicit deletion and replacement use the same overridable operations. A completed deletion awaits the cascade over the dependents it identified, without promising a transactional snapshot.

### Freshness and expiration

Durations are milliseconds:

- `ttl: 0` means no expiration and no stale transition.
- Otherwise, `staleAt` is publication time plus `ttl`.
- `expiresAt` is `staleAt` plus the additional `staleTtl` window.
- `staleTtl: 0` means no stale window.

Reads enforce expiration immediately, independently of physical cleanup, which may run later.

### Expiration bound

A parent bounds the expiration of its descendants, so that nothing outlives what it depends on:

- When an entry is written, its `expiresAt` is the earliest among the requested one and the `expiresAt` of each parent that exists at that moment.
- A persistent parent imposes no bound. A parent that does not exist yet imposes none either: its future children can request any time to live.
- A persistent entry with an expiring parent becomes expiring.
- When a parent is written for the first time and children already declare it, it bounds them, and through them their own descendants, recursively. This can impose an expiration on entries that had none.
- The earliest expiration always wins, at every level.

`staleAt` is not adjusted. It can end up later than `expiresAt`, which is harmless because the entry is removed first.

The originally requested time to live is not retained, so a bound is never lifted afterwards. Replacing a parent deletes its descendants anyway.

The bound is best-effort like everything else. An entry written while its parent is changing can escape it and survive until its own expiration.

Because of the bound, expiration never cascades: when an entry expires, its descendants have expired already or expire at the same instant by themselves. Neither entering the stale window nor final expiration triggers a deletion cascade. Tags never propagate expiration.

## Protected extension model

Policy lives in the Server. Each cache operation is implemented by a symbol-named Server method, invoked by the default `[kHandle]` for the corresponding message type. Every default helper that participates in policy, traversal, or data access is also symbol-addressable and overridable.

Symbols are declared in their owning modules and exported through the package entry points. They act as protected/friend members by convention, rather than using JavaScript private methods or TypeScript access restrictions.

```ts
export const kGet = Symbol('plt.memoria.server.get')

// Inside a Server subclass:
[kGet] (id: string, options: GetOptions): Promise<Entry<T> | undefined> {
  return super[kGet](id, options)
}
```

The Server exposes `kInitialize`, `kClose`, `kGet`, `kSet`, `kDelete`, `kList`, `kListByTags`, `kChildren`, and `kPublish`, in addition to the protocol methods. Enumeration methods receive the offset and limit of the requested batch. Code running on the Server's thread that needs the public interface uses a Client.

Deletion additionally carries an internal shared traversal context:

```ts
export interface DeleteContext {
  visited: Set<string>
  reason: 'delete' | 'expire'
}

// Symbol method signature inside Server:
[kDelete](
  id: string,
  context: DeleteContext
): Promise<void>
```

The context is created once for a deletion flow. With reason `delete`, descendant calls share `visited` and dispatch through the overridable deletion method. A specialization can select additional dependents through `[kListByTags]()` and traverse them in the same flow. No complete dependency graph needs to be computed during writes.

With reason `expire`, the default implementation removes only that entry and does not traverse descendants, which expire by themselves. This reason is used only without a Storage.

Client subclasses add operations or adapt messages; they do not define policy.

## Storage

By default a Server is the authoritative, in-memory holder of its cache. The application can opt into sharing the cache with other processes and hosts by passing a Storage:

```ts
const server = new Server({ storage: new ValkeyStorage({ prefix: 'responses' }) })
```

Storage is an option rather than a Server subclass, so it combines with any specialization of `Server`. Clients are unaffected: they still talk only to their Server, and only the Server talks to the Storage.

```ts
export interface Storage {
  readonly initialized: boolean
  initialize(): Promise<void>
  close(): Promise<void>
}
```

The common contract covers lifecycle only. Data access, expiration, and change propagation are specific to each implementation, which the Server drives through that implementation's own operations. The Server initializes its Storage during `initialize()` if it is not initialized yet, and closes it during `close()`.

Storage implementations live in separate entry points and load their dependencies lazily with `await import()` during `initialize()`. Importing Memoria never loads a storage driver, and a missing driver fails initialization with `MEMORIA_MISSING_DEPENDENCY`.

With a Storage configured, the Server's behavior changes as follows:

- **Source of truth.** The Storage holds the cache. The Server's memory becomes a local copy of the entries it has read or written.
- **Reads.** `get()` is served from the local copy and falls back to the Storage on a local miss.
- **Enumeration.** `list()`, `listByTags()`, and `children()` always query the Storage, because other processes write to it and local indexes would be incomplete.
- **Writes and deletions.** They are applied to the Storage, then to the local copy. Cascades still run in the Server through the protected deletion flow, invoked for every descendant exactly as without a Storage.
- **Capacity.** `maxEntries` bounds only the local copy and is local to the process. When the local copy is full, writes still reach the Storage and the entry is simply not retained locally. `MEMORIA_FULL` is never raised.
- **Expiration.** The Storage removes expired entries by itself. The Server runs no expiration timer for shared data and does not observe expirations: no `expire` event is emitted and the protected deletion flow is not invoked with reason `expire`. Reads still enforce expiration immediately.
- **Notifications.** Events originating in other processes reach the Server through the Storage. The Server drops its local copy of the affected entry and delivers the event to its subscribed Clients. It does not start a cascade or republish the event.
- **Clocks.** Timestamps come from each Server's local clock. Clock differences between hosts shift freshness and expiration by the same amount, which is part of the best-effort contract.

Storage failures reject the affected operation with `MEMORIA_STORAGE_ERROR`.

## Lifecycle

### Server

- `initialize()` starts expiration processing and begins accepting connections. Before it completes, `connect()` fails with `MEMORIA_NOT_INITIALIZED`.
- `close()` is explicit and belongs to the code that created the Server. It stops accepting requests, stops expiration processing, completes operations in progress, and closes every port. Connected Clients observe a disconnection.
- A Server does not close when its last Client disconnects; new Clients can still connect.
- A Server keeps its thread alive until it is closed. Otherwise a worker hosting only a Server would exit immediately.

### Client

- `initialize()` performs the connection handshake described above.
- `close()` closes only its own port. It rejects new operations, awaits responses in progress, and then closes. It affects neither the Server nor other Clients.
- A Client does not keep its thread alive by itself: its port holds the thread only while requests are pending. A registered listener alone does not prevent the process from exiting.

### Common rules

Callers must await `initialize()` before other operations. Concurrent initialization calls share one promise; successful repeated calls are no-ops. A failed initialization leaves `initialized` false and may be explicitly retried.

`close()` is idempotent and shares its completion promise. An instance cannot be reopened. Shutdown coordinates with initialization already in progress so that newly acquired resources are not leaked.

## Failures

**The Server stops or its thread exits.** The Client detects the closed port. Every pending request fails with `MEMORIA_DISCONNECTED`, disconnect listeners are invoked, and the Client becomes permanently closed: later operations fail with `MEMORIA_CLOSED`. There is no automatic reconnection. The data is lost with the Server, so the application creates a new Client once a Server is available again.

```ts
export type DisconnectListener = (error: Error) => void
```

**A Client stops or its thread exits.** The Server detects the closed port and removes that peer and its subscription. Mutations already received from it are completed, including their cascades; their responses are discarded.

**An operation fails in the Server.** The Server answers with an error message, and the corresponding Client call rejects with the same stable code.

**The Server is alive but does not answer.** The port stays open, so requests would remain pending. `requestTimeout` optionally bounds the wait; it is disabled by default. An expired request fails with `MEMORIA_TIMEOUT`, and its mutation may still have been applied.

## Notifications

```ts
export interface CacheEvent {
  type: 'upsert' | 'delete' | 'expire'
  id: string
  source: string
}

export type CacheListener = (event: CacheEvent) => void
export type Unsubscribe = () => void
```

- `upsert`: an entry was created or replaced.
- `delete`: an entry was removed explicitly or through a dependent cascade.
- `expire`: an entry was removed because of final expiration. It is emitted only without a Storage.

A removal emits one event. Each expired entry emits its own `expire`; expiration deletes no descendants, so it emits no `delete`. Events follow the corresponding applied mutation; an individual event does not imply completion of the entire cascade. A replacement can emit `delete` followed by `upsert`.

Notifications describe changes; receivers do not execute cascades in response. The Server's mutation path owns propagation.

The Server delivers events directly on the Client ports. No broadcast channel is involved.

- Events are sent only to subscribed Clients. A Client tells the Server when its first listener is registered and when its last one is removed, and dispatches received events to its own listeners.
- `source` identifies the origin of the mutation. Each Client and each Server has a unique identity for its lifetime, exposed as `id`. Mutations requested by a Client carry that Client's identity; expirations carry the Server's.
- A Client also receives events for its own mutations. Listeners that do not want them compare `event.source` with `client.id`.
- The Server sends the events of a mutation before the response to that mutation. Both travel on the same port, so when `await client.set()` resolves, that Client's listeners have already observed the `upsert`.
- There is no ordering guarantee across Clients: each port has its own order, and different Clients can observe events at different times.

Every event passes through `[kPublish](event)` on the Server. A Server subclass can override it to observe or extend publication without a Client. Mutation paths remain responsible for completing their identified cascades even when no Client is subscribed.

## Expiration processing

This section applies without a Storage. With one, the Storage removes expired entries by itself and the Server runs no timer.

The Server does not poll at a fixed interval. It keeps a single timer armed on the nearest final expiration among its entries. When the timer fires, the Server processes a bounded batch of due entries and rearms the timer on the next expiration. If more entries are due than one batch allows, processing continues on a later turn of the event loop, so Client requests are not starved. When no entry has an expiration, there is no timer and no background work.

`expirationResolution` sets the minimum granularity of the timer, in milliseconds. Expirations closer together than this value are processed by the same firing, which avoids one timer per entry. Physical removal and `expire` events can therefore be delayed by up to that amount; reads are unaffected, since they enforce expiration immediately.

The timer is a `setTimeout`, so it is subject to event loop delay. A busy Server thread, a long cascade, or a slow protected override postpones the firing, and bounded batches spread a large backlog over several turns. `expiresAt` is therefore the earliest instant at which an entry can be removed, not the instant at which it is removed. The delay between the two is unbounded in principle and adds to `expirationResolution`.

Before processing a due entry, the Server rechecks its current metadata, since the entry may have been renewed. It then invokes the protected deletion flow with reason `expire`, which removes that entry and its index references. It does not traverse descendants: because of the expiration bound, they are due at the same time or earlier and are processed as entries of their own. The structure that orders entries by expiration is an implementation detail.

Cleanup is idempotent and best-effort. A renewal racing after the recheck may still be deleted. Reads independently reject expired entries even if cleanup is delayed.

## Errors

Application errors have stable codes, defined centrally using the package's error convention. Underlying failures retain their `cause`.

| Code | Meaning |
| --- | --- |
| `MEMORIA_NOT_INITIALIZED` | Operation attempted before initialization completed |
| `MEMORIA_CLOSED` | Operation attempted during or after closure |
| `MEMORIA_INITIALIZATION_FAILED` | Initialization failed |
| `MEMORIA_CONNECT_FAILED` | The Client could not reach its Server within `connectTimeout` |
| `MEMORIA_DISCONNECTED` | The connection closed while a request was pending |
| `MEMORIA_TIMEOUT` | A request exceeded `requestTimeout` |
| `MEMORIA_UNKNOWN_MESSAGE` | The Server received a request type it does not handle |
| `MEMORIA_SERIALIZATION_FAILED` | A message or value could not be serialized or cloned |
| `MEMORIA_FULL` | A new entry was rejected because `maxEntries` was reached, without a Storage |
| `MEMORIA_STORAGE_ERROR` | A Storage operation failed |
| `MEMORIA_MISSING_DEPENDENCY` | A Storage driver is not installed |
| `MEMORIA_CLOSE_FAILED` | Resource shutdown failed |

Multiple shutdown failures are retained in the error cause. Expiration failures must be observable through the Server's error reporting. Missing entries, expired reads, and deletions with no matching entries are normal results, not errors.

## Future improvements

- **Native storage.** The Server could keep entries and indexes in a local Rust/WebAssembly module for more compact storage.
- **Serialized values.** Storing values already serialized would give exact sizes, allow a byte-based limit, and move deserialization from the Server's thread to the Clients.
- **Indexed enumeration.** Data structures that support seeking would remove the cost of skipping the offset in each iterator batch.
