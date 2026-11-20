# Memoria design

Memoria is a generic hierarchical cache. Each caller-supplied identifier identifies one value. Entries can have multiple parents and arbitrary tags.

A cache is held in memory by one `Server`. Any number of `Client` instances, on the same thread or on other threads of the process, access it through message ports. The Server owns the only copy of the data and runs every policy decision; Clients forward operations and receive results.

This document defines the in-memory design and the common contract. A Server can optionally be given a Storage that shares the cache with other processes; the only one defined so far is described in [Valkey storage](#valkey-storage), at the end of this document.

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
  id: string;
  value: T;
  parentIds: string[];
  tags: string[];
  createdAt: number;
  updatedAt: number;
  staleAt: number | null;
  expiresAt: number | null;
}
```

- Identifiers are caller-supplied keys identifying individual entries.
- Parent identifiers refer to entries in the same cache. Parents may be declared before they exist.
- Multiple parents are allowed. Deleting any parent recursively deletes a shared child, even when other parents remain.
- Cycles among parents are tolerated, not rejected. Entries in a cycle bound each other's expiration, and updating or deleting one of them deletes the others. An entry cannot be its own parent: the Server removes its identifier from its own `parentIds`.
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
const server = new Server({ name: "responses", ttl: 60_000 });
await server.initialize();

// On any thread of the process, including the Server's own thread.
const client = new Client({ name: "responses", serverThreadId: 0 });
await client.initialize();

await client.set("a", value, { tags: ["x"] });
```

- A `Server` holds exactly one cache. Applications needing several caches create several Servers, on the same thread or on different ones, and distinguish them by `name`.
- Memoria never creates threads. The application instantiates the Server on the thread it wants.
- Connections form a star: each Client has one dedicated `MessageChannel` to its Server. Clients never communicate with each other.
- There is no separate in-thread implementation. A Client on the Server's thread uses the same channel, with both ports living on that thread. Behavior, copying semantics, and extension points are identical in both arrangements.
- Expiration and dependency cascades run only in the Server.

```ts
export interface ServerOptions {
  name?: string;
  ttl?: number;
  staleTtl?: number;
  maxEntries?: number;
  expirationResolution?: number;
  storage?: Storage;
}

export interface ClientOptions {
  name?: string;
  serverThreadId?: number;
  port?: MessagePort;
  connectTimeout?: number;
  requestTimeout?: number;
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

| Method                      | Side   | Purpose                                                        |
| --------------------------- | ------ | -------------------------------------------------------------- |
| `[kSerialize](message)`     | Both   | Returns `{ message, transferList }` before a message is posted |
| `[kDeserialize](message)`   | Both   | Applied to every received message                              |
| `[kRequest](type, payload)` | Client | Sends a request and resolves with its result                   |
| `[kHandle](message, peer)`  | Server | Dispatches a request by type and returns its result            |

A custom operation is an additional message type agreed on by a Client subclass and a Server subclass:

```ts
class ResponseClient extends Client {
  findVariant(request) {
    return this[kRequest]("response-cache.find-variant", { request });
  }
}

class ResponseServer extends Server {
  [kHandle](message, peer) {
    if (message.type === "response-cache.find-variant") {
      return this.#findVariant(message.request);
    }

    return super[kHandle](message, peer);
  }
}
```

A request with an unknown type fails with `MEMORIA_UNKNOWN_MESSAGE`.

Structured cloning preserves an error's name, message, stack, and cause, but not additional properties. Error messages therefore carry the stable code explicitly, and the Client rebuilds an error exposing the same code.

## Client interface

The following TypeScript declarations describe the contract implemented by `Client`.

```ts
export type TagFilter = readonly (string | readonly string[])[];

export interface GetOptions {
  allowStale?: boolean;
}

export interface SetOptions {
  parentIds?: readonly string[];
  tags?: readonly string[];
  ttl?: number;
  staleTtl?: number;
}

export interface ListOptions {
  withValues?: boolean;
  expired?: boolean;
}

export interface ChildrenOptions extends ListOptions {
  recursive?: boolean;
}

export interface IteratorOptions extends ListOptions {
  batchSize?: number;
  offset?: number;
}

export interface ChildrenIteratorOptions extends IteratorOptions {
  recursive?: boolean;
}

export type ListItem<T, O extends ListOptions> = O extends { withValues: true }
  ? Entry<T>
  : O extends { withValues?: false }
    ? string
    : string | Entry<T>;

export interface CacheAPI<T = unknown> {
  readonly id: string;
  readonly initialized: boolean;

  initialize(): Promise<void>;
  close(): Promise<void>;

  get(id: string, options?: GetOptions): Promise<Entry<T> | undefined>;
  set(id: string, value: T, options?: SetOptions): Promise<void>;
  delete(id: string): Promise<void>;
  updateValidity(id: string, expiresAt: number | null): Promise<void>;

  list<O extends ListOptions = {}>(options?: O): Promise<ListItem<T, O>[]>;
  listByTags<O extends ListOptions = {}>(
    tags: TagFilter,
    options?: O,
  ): Promise<ListItem<T, O>[]>;
  children<O extends ChildrenOptions = {}>(
    id: string,
    options?: O,
  ): Promise<ListItem<T, O>[]>;

  listIterator<O extends IteratorOptions = {}>(
    options?: O,
  ): AsyncIterableIterator<ListItem<T, O>>;
  listByTagsIterator<O extends IteratorOptions = {}>(
    tags: TagFilter,
    options?: O,
  ): AsyncIterableIterator<ListItem<T, O>>;
  childrenIterator<O extends ChildrenIteratorOptions = {}>(
    id: string,
    options?: O,
  ): AsyncIterableIterator<ListItem<T, O>>;

  subscribe(listener: CacheListener): Unsubscribe;
  onDisconnect(listener: DisconnectListener): Unsubscribe;
}
```

All operations are asynchronous in every arrangement; there are no synchronous variants.

### Reads and enumeration

`get()` returns the value and metadata, or `undefined` when the entry is missing, expired, or stale without `allowStale: true`.

`list()`, `listByTags()`, and `children()` return identifiers by default. With `withValues: true`, they return complete entries. Enumeration includes fresh and stale entries; `expired: true` also includes expired entries that have not been removed yet. Each of these methods is a single request with a single response.

`children()` returns direct children by default. `recursive: true` traverses all descendants, deduplicating identifiers and excluding the starting identifier.

Tag filters select the union of outer terms and the intersection within each nested group:

```ts
client.listByTags(["a", "b"]); // Entries with a or b.
client.listByTags([["a", "b"]]); // Entries with both a and b.
```

An empty filter selects nothing; empty inner groups also select nothing.

Iterators default to `batchSize: 10` and `offset: 0`. Iteration is stateless: the Client requests one batch at a time, each request carrying its offset and batch size, and the Server keeps no cursor between batches. Nothing needs to be released when an iteration is abandoned or its Client disappears. Each batch restarts the traversal and skips the offset, so a complete iteration costs more than a single listing.

Enumeration returns entries by ascending `updatedAt`, from the least recently written to the most recently written. This holds for `list()`, `listByTags()`, direct `children()`, and their iterators. Recursive `children()` follows traversal order: each level is ordered by `updatedAt`, but the complete result is not globally sorted.

Listing remains a debugging-oriented, best-effort operation: there is no snapshot, and concurrent changes can cause omissions or duplicates. A replaced entry moves to the end of the order. Recursive traversal still tracks visited identifiers to terminate safely.

### Writes

`set()` replaces an entry completely. Omitted tags and parents become empty arrays. The Server removes the entry's own identifier and duplicates from `parentIds` before anything else, so an entry is never its own parent. Omitted `ttl` uses the Server default; `staleTtl` uses the configured default, or zero. Without a configured time to live, entries are persistent.

For an existing entry, the default sequence is:

1. Read the previous metadata, retaining its `createdAt`.
2. Invoke the protected deletion path with reason `replace`, which deletes the previous entry and all its descendants.
3. Await deletion and the identified dependent cascade.
4. Bound the new expiration by the entry's existing parents.
5. Write the replacement value, metadata, and indexes.
6. Emit `update` after the write completes.

The previous metadata read in the first step decides the event: `update` when an entry existed, `create` otherwise.

Replacement always deletes descendants; there is no way to replace an entry while keeping its children. Applications that need to change data without invalidating dependents keep that data in a separate entry and use the parent only as a grouping node. A parent does not even need to be written: children can declare it, and deleting its identifier still deletes them.

First writes do not delete or cascade, and emit `create`. Updates retain `createdAt`; new entries receive the current timestamp. Every write sets `updatedAt` to the current timestamp.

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

`updateValidity()` changes the expiration of an existing entry without replacing it, and therefore without deleting its descendants. `expiresAt` is a timestamp in Unix milliseconds, or `null` for no expiration. An absent entry is not an error. `staleAt` is not changed, so extending an entry lengthens only its stale window.

The Server compares the requested expiration with the current one and dispatches to one of two protected operations, which a specialization can also call directly:

- `[kLimitValidity](id, expiresAt, context)` lowers it, and then lowers the descendants that would otherwise outlive the entry, recursively. A descendant that already expires no later is left unchanged and is not traversed further. The traversal carries the shared context described in the protected extension model. The default write path uses this operation to apply the bound.
- `[kExtendValidity](id, expiresAt)` raises it, never beyond the entry's existing parents. Descendants are not touched: they keep the expiration they already have.

`[kExtendValidity]()` also accepts `null`, which makes the entry persistent when all its existing parents are. Both compare the requested expiration with the current one and do nothing when the entry would move in the wrong direction. Neither operation changes `updatedAt`. Every entry whose expiration actually changes emits `updateValidity`, including the descendants lowered by `[kLimitValidity]()`. With a Storage, the event also makes the other Servers drop their local copy of the entry, which they reload on their next read.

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

The Server exposes `kInitialize`, `kClose`, `kGet`, `kSet`, `kDelete`, `kList`, `kListByTags`, `kChildren`, `kLimitValidity`, `kExtendValidity`, and `kPublish`, in addition to the protocol methods. Enumeration methods receive the offset and limit of the requested batch. Code running on the Server's thread that needs the public interface uses a Client.

Every operation that can traverse dependencies carries a shared traversal context:

```ts
export interface TraversalContext {
  visited: Set<string>
  target: string
  reason: 'delete' | 'replace' | 'expire' | 'limit' | 'children'
}

// Symbol method signatures inside Server:
[kDelete](id: string, context: TraversalContext): Promise<void>

[kLimitValidity](
  id: string,
  expiresAt: number,
  context: TraversalContext
): Promise<void>

[kChildren](
  id: string,
  options: ChildrenOptions,
  context: TraversalContext
): Promise<ListItem<T, ChildrenOptions>[]>
```

The context is created once per flow, by the operation that starts it, and passed unchanged to every nested call. `target` is the identifier the flow started from. `visited` holds the identifiers already processed: a call for an identifier it contains returns immediately, which is what makes every traversal terminate on cycles and on multiple paths to the same entry. No recursive operation exists without a context.

| Reason | Flow | Traverses descendants |
| --- | --- | --- |
| `delete` | Explicit deletion | Yes |
| `replace` | Deletion of the previous entry during `set()` | Yes |
| `expire` | Removal of an expired entry, without a Storage | No |
| `limit` | Lowering of an expiration through `[kLimitValidity]()` | Yes, while a descendant expires later |
| `children` | `children()` with `recursive: true` | Yes |

With reason `delete` or `replace`, descendant calls dispatch through the overridable deletion method. A specialization can select additional dependents through `[kListByTags]()` and traverse them in the same flow. No complete dependency graph needs to be computed during writes.

Reason `replace` is used when `set()` replaces an existing entry. It behaves like `delete`, except that the default implementation emits no `delete` event for `target`: its replacement is announced by `update`. Descendants still emit `delete`.

With reason `expire`, the default implementation removes only that entry and does not traverse descendants, which expire by themselves. This reason is used only without a Storage.

Client subclasses add operations or adapt messages; they do not define policy.

## Storage

By default a Server is the authoritative, in-memory holder of its cache. The application can opt into sharing the cache with other processes and hosts by passing a Storage:

```ts
const server = new Server({
  storage: new ValkeyStorage({ prefix: "responses" }),
});
```

Storage is an option rather than a Server subclass, so it combines with any specialization of `Server`. Clients are unaffected: they still talk only to their Server, and only the Server talks to the Storage.

```ts
export type StorageEvent =
  | {
      type: "create" | "update" | "delete" | "updateValidity";
      id: string;
      source: string;
    }
  | { type: "invalidate"; id: string | null };

export type StorageListener = (event: StorageEvent) => void;

export interface StorageGetOptions {
  withValue?: boolean;
}

export interface StorageListOptions {
  offset: number;
  limit: number;
  withValues?: boolean;
}

export interface Storage<T = unknown> {
  readonly initialized: boolean;
  initialize(): Promise<void>;
  close(): Promise<void>;
  subscribe(listener: StorageListener): void;

  get(id: string, options?: StorageGetOptions): Promise<Entry<T> | undefined>;
  set(entry: Entry<T>): Promise<void>;
  delete(id: string): Promise<void>;
  updateValidity(id: string, expiresAt: number | null): Promise<void>;

  list(options: StorageListOptions): Promise<(string | Entry<T>)[]>;
  listByTags(
    tags: TagFilter,
    options: StorageListOptions,
  ): Promise<(string | Entry<T>)[]>;
  children(
    id: string,
    options: StorageListOptions,
  ): Promise<(string | Entry<T>)[]>;

  publish(event: CacheEvent): Promise<void>;
}
```

The Server keeps all policy and drives the Storage through this contract, so any Storage works with any specialization of `Server`. The Storage only executes primitives, each on a single entry:

- `get()` returns an entry, or `undefined` when it is absent. Without `withValue`, the value is not loaded and only metadata is returned. The Server applies freshness rules to the result.
- `set()` writes a complete entry and its index references. The Server has already bounded `expiresAt` and removed the previous entry; the Storage does not read parents or cascade.
- `delete()` removes one entry and its index references. It does not traverse descendants: the Server invokes it for each entry of the cascade. An absent entry is not an error.
- `updateValidity()` sets the expiration of an existing entry and of its index references to the given value, unconditionally, and does nothing when the entry is absent. `null` makes the entry persistent. Whether an expiration must be lowered or raised, by how much, and on which descendants, is decided by the Server, which reads the current expirations first.
- `list()`, `listByTags()`, and `children()` return one batch, ordered by ascending `updatedAt`: identifiers, or complete entries with `withValues`. `children()` returns direct children only, also for an absent parent; recursion stays in the Server.
- `publish()` forwards an event of this Server's own mutations to the other Servers sharing the cache. The Server invokes it from `[kPublish]()` only for events it originated, never for events received through the listener, so nothing is republished.

The Server initializes its Storage during `initialize()` if it is not initialized yet, and closes it during `close()`.

The Storage notifies the Server through the listener registered with `subscribe()`. The Server registers it before initializing the Storage, so no entry is cached locally while its changes could go unnoticed.

- `create`, `update`, `delete`, `updateValidity`: another Server applied that mutation. The Server drops its local copy of the entry and delivers the event to its subscribed Clients.
- `invalidate`: the local copy of that entry is no longer reliable, for a reason the Storage cannot qualify. The Server drops it and delivers nothing to Clients. A `null` identifier invalidates the entire local copy.

Storage implementations live in separate entry points and load their dependencies lazily with `await import()` during `initialize()`. Importing Memoria never loads a storage driver, and a missing driver fails initialization with `MEMORIA_MISSING_DEPENDENCY`.

With a Storage configured, the Server's behavior changes as follows:

- **Source of truth.** The Storage holds the cache. The Server's memory becomes a local copy of the entries it has read or written.
- **Reads.** `get()` is served from the local copy and falls back to the Storage on a local miss.
- **Enumeration.** `list()`, `listByTags()`, and `children()` always query the Storage, because other processes write to it and local indexes would be incomplete.
- **Writes and deletions.** They are applied to the Storage, then to the local copy. Cascades still run in the Server through the protected deletion flow, invoked for every descendant exactly as without a Storage.
- **Capacity.** `maxEntries` bounds only the local copy and is local to the process. When the local copy is full, writes still reach the Storage and the entry is simply not retained locally. `MEMORIA_FULL` is never raised.
- **Expiration.** The Storage removes expired entries by itself. The Server runs no expiration timer for shared data and expiration emits no event: no `expire` is delivered and the protected deletion flow is not invoked with reason `expire`. Reads still enforce expiration immediately.
- **Notifications.** Events originating in other processes reach the Server through the Storage listener described above. The Server drops its local copy of the affected entry and delivers the event to its subscribed Clients. It does not start a cascade or republish the event.
- **Clocks.** Timestamps come from each Server's local clock. Clock differences between hosts shift freshness and expiration by the same amount, which is part of the best-effort contract.

Storage failures reject the affected operation with `MEMORIA_STORAGE_ERROR`.

## Lifecycle

### Server

- `initialize()` starts expiration processing and begins listening for connect messages.
- Before it completes, the Server does not listen for `workerMessage`, so connect messages are not received: the Client keeps retrying and fails with `MEMORIA_CONNECT_FAILED` if `connectTimeout` elapses first. The manual `server.connect()` is a direct call and fails with `MEMORIA_NOT_INITIALIZED`.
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
export type DisconnectListener = (error: Error) => void;
```

**A Client stops or its thread exits.** The Server detects the closed port and removes that peer and its subscription. Mutations already received from it are completed, including their cascades; their responses are discarded.

**An operation fails in the Server.** The Server answers with an error message, and the corresponding Client call rejects with the same stable code.

**The Server is alive but does not answer.** The port stays open, so requests would remain pending. `requestTimeout` optionally bounds the wait; it is disabled by default. An expired request fails with `MEMORIA_TIMEOUT`, and its mutation may still have been applied.

## Notifications

```ts
export interface CacheEvent {
  type: "create" | "update" | "updateValidity" | "delete" | "expire";
  id: string;
  source: string;
}

export type CacheListener = (event: CacheEvent) => void;
export type Unsubscribe = () => void;
```

- `create`: an entry was written and none existed with that identifier.
- `update`: an existing entry was replaced.
- `updateValidity`: the expiration of an existing entry was changed without replacing it, explicitly or by the expiration bound.
- `delete`: an entry was removed explicitly or through a dependent cascade.
- `expire`: an entry was removed because of final expiration. It is emitted only without a Storage.

A removal emits one event. Each expired entry emits its own `expire`; expiration deletes no descendants, so it emits no `delete`. Events follow the corresponding applied mutation; an individual event does not imply completion of the entire cascade. A replacement emits `delete` for each removed descendant, followed by one `update` for the entry. The replaced entry itself emits no `delete`, because its deletion flow runs with reason `replace`.

Notifications describe changes; receivers do not execute cascades in response. The Server's mutation path owns propagation.

The Server delivers events directly on the Client ports. No broadcast channel is involved.

- Events are sent only to subscribed Clients. A Client tells the Server when its first listener is registered and when its last one is removed, and dispatches received events to its own listeners.
- `source` identifies the origin of the mutation. Each Client and each Server has a unique identity for its lifetime, exposed as `id`. Mutations requested by a Client carry that Client's identity; expirations carry the Server's.
- A Client also receives events for its own mutations. Listeners that do not want them compare `event.source` with `client.id`.
- The Server sends the events of a mutation before the response to that mutation. Both travel on the same port, so when `await client.set()` resolves, that Client's listeners have already observed the `create` or `update`.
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

| Code                            | Meaning                                                                      |
| ------------------------------- | ---------------------------------------------------------------------------- |
| `MEMORIA_NOT_INITIALIZED`       | Operation attempted before initialization completed                          |
| `MEMORIA_CLOSED`                | Operation attempted during or after closure                                  |
| `MEMORIA_INITIALIZATION_FAILED` | Initialization failed                                                        |
| `MEMORIA_CONNECT_FAILED`        | The Client could not reach its Server within `connectTimeout`                |
| `MEMORIA_DISCONNECTED`          | The connection closed while a request was pending                            |
| `MEMORIA_TIMEOUT`               | A request exceeded `requestTimeout`                                          |
| `MEMORIA_UNKNOWN_MESSAGE`       | The Server received a request type it does not handle                        |
| `MEMORIA_SERIALIZATION_FAILED`  | A message or value could not be serialized or cloned                         |
| `MEMORIA_FULL`                  | A new entry was rejected because `maxEntries` was reached, without a Storage |
| `MEMORIA_STORAGE_ERROR`         | A Storage operation failed                                                   |
| `MEMORIA_MISSING_DEPENDENCY`    | A Storage driver is not installed                                            |
| `MEMORIA_CLOSE_FAILED`          | Resource shutdown failed                                                     |

Multiple shutdown failures are retained in the error cause. Expiration failures must be observable through the Server's error reporting. Missing entries, expired reads, and deletions with no matching entries are normal results, not errors.

## Future improvements

- **Native storage.** The Server could keep entries and indexes in a local Rust/WebAssembly module for more compact storage.
- **Serialized values.** Storing values already serialized would give exact sizes, allow a byte-based limit, and move deserialization from the Server's thread to the Clients.
- **Indexed enumeration.** Data structures that support seeking would remove the cost of skipping the offset in each iterator batch.

## Valkey storage

`ValkeyStorage` is an optional Storage for a Memoria `Server`, as defined in [Storage](#storage). It shares one cache among Servers running in different processes and hosts. Only the Server talks to Valkey; Clients keep talking to their Server and are unaware of it.

```ts
const server = new Server({
  storage: new ValkeyStorage({ prefix: "responses" }),
});
```

### Requirements

The design assumes a server that the application cannot configure or extend. It relies on hash field expiration, which lets every piece of cache state expire by itself, so no process has to watch for expirations.

- **Valkey 9.0 or later, or Redis 8.0 or later.** These are the first versions providing `HSETEX`, which writes hash fields and their expiration in one command.
- **Standalone or cluster mode.**

| Feature                      | Used           | Reason                                                                             |
| ---------------------------- | -------------- | ---------------------------------------------------------------------------------- |
| Hashes with field expiration | Yes            | Entries and indexes that clean themselves up                                       |
| Pipelines                    | Yes            | Fewer round trips; no transactional meaning                                        |
| Publish/subscribe            | Yes            | Change events between Servers                                                      |
| Client-side tracking         | When supported | Extra invalidation of local copies                                                 |
| Lua scripts and Functions    | No             | Not triggers, add operational constraints, and would move policy out of the Server |
| Modules                      | No             | May not be installable                                                             |
| Keyspace notifications       | No             | Require server configuration and are not always available                          |
| Runtime configuration        | No             | `CONFIG` may be restricted                                                         |

The design has not been validated against a real deployment yet.

### Driver

The Valkey client is `iovalkey`, declared as an optional peer dependency. `ValkeyStorage` lives in its own entry point and loads the client with `await import()` during `initialize()`. Applications that use only the in-memory cache never install or load it. A missing client fails initialization with `MEMORIA_MISSING_DEPENDENCY`.

Publish/subscribe requires a dedicated connection, so each `ValkeyStorage` owns one connection for commands and one for subscriptions. Connections belong to the instance that created them and are released when it closes.

### Role of memory

Valkey is the source of truth. The Server's memory is a local copy of entries it has read or written, bounded by `maxEntries`, which is local to the process.

- `get()` is served from the local copy and falls back to Valkey.
- Enumeration always queries Valkey.
- Writes and deletions are applied to Valkey and then to the local copy.
- When the local copy is full, writes still reach Valkey; the entry is simply not retained locally.

### Keys

Every key and the event channel live under the cache prefix, without exception. Two caches with different prefixes on the same Valkey are fully independent.

Every key name, and the event channel name, has the form:

```
<prefix>:v<V>:<rest>
```

- `<prefix>` is the cache prefix. It must not contain `{` or `}`, which would interfere with the hash tags described below.
- `v<V>` is the storage schema version. It is implicit in every key, so an incompatible change of layout uses a new version and never reads or corrupts keys written by an older one. Two versions under the same prefix behave as independent caches.
- `<rest>` is one of the names in the table below.

| Key, after `<prefix>:v<V>:` | Type | Content                           | Expiration                                |
| --------------------------- | ---- | --------------------------------- | ----------------------------------------- |
| `entry:{<id>}`              | Hash | Metadata and value of the entry   | The whole key, at the entry's `expiresAt` |
| `entry:{<id>}:children`     | Hash | One field per direct child        | Each field, at that child's `expiresAt`   |
| `tag:<tag>`                 | Hash | One field per entry with that tag | Each field, at that entry's `expiresAt`   |
| `entries`                   | Hash | One field per entry               | Each field, at that entry's `expiresAt`   |

For example, entry `a` in cache `responses` with schema version 1 is stored at `responses:v1:entry:{a}`.

The entry hash has flat fields. The two list-valued fields are JSON-encoded, since identifiers and tags can contain any separator:

| Field                    | Content                                          |
| ------------------------ | ------------------------------------------------ |
| `id`                     | Entry identifier                                 |
| `parentIds`              | JSON-encoded list                                |
| `tags`                   | JSON-encoded list                                |
| `createdAt`, `updatedAt` | Unix milliseconds                                |
| `staleAt`, `expiresAt`   | Unix milliseconds; absent for persistent entries |
| `value`                  | Serialized value                                 |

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

### Cluster

In cluster mode, Valkey places a key according to the text between the first `{` and `}` of its name, the hash tag.

- **The hash tag is the entry identifier.** The two keys of an entry, `entry:{<id>}` and `entry:{<id>}:children`, are stored together, while different entries spread across the cluster and balance storage.
- **Indexes are placed independently.** Each `tag:<tag>` and the `entries` hash is a single key in its own slot. A heavily used tag is one large key on one node, and every write of the cache touches `entries`. If that becomes a bottleneck, `entries` can later be split into several keys without changing the rest of the design.
- **Every command addresses a single key.** No operation requires keys of different entries to share a slot.
- **A write touches several nodes**: the entry, the hash of each of its tags, the children hash of each of its parents, and `entries`. These steps are not atomic.
- **Events use classic publish/subscribe**, which forwards each message to every node. Sharded publish/subscribe is a possible later optimization.

### Expiration

Valkey expires everything by itself. No Server watches for expirations: there is no expiration index, no leader, and no timer on shared data.

This works because of the [expiration bound](#expiration-bound): an entry never expires after its existing parents, so when a parent's key expires its descendants are gone already or go at the same instant. Nothing has to cascade.

Consequences:

- **Expiration emits no event.** No `expire` event is delivered and the protected deletion flow is never invoked with reason `expire`. With native tracking the Server does receive a signal when a key expires, but the signal does not say why the key changed: it reaches the Server as `invalidate` and only drops the local copy. Behavior is therefore the same with and without tracking.
- **Reads enforce expiration** from the entry's own `expiresAt` in every Server, independently of when Valkey physically removes the key.
- **Index fields expire with their entry**, so indexes clean themselves up without anyone knowing which tags an expired entry had.
- **No deletion by tag on expiration.** Tags do not propagate expiration, and no policy can run when an entry expires.

#### Applying the bound

When an entry is written, the Server reads `expiresAt` from each of its parents and uses the earliest among those and the requested one. That value becomes the expiration of the entry key and of the entry's fields in every index.

When a parent is written for the first time and children already declare it, the Server lowers the expiration of those children through `[kLimitValidity]()`. It lists them with the Storage's `children()`, which reads `entry:{<id>}:children`, reads the `expiresAt` of each one, and calls `updateValidity()` only for those that expire later than the parent. It then continues with the children of each updated child. A child that is left unchanged is not traversed further, since its descendants already expire no later than it does.

`updateValidity()` in `ValkeyStorage` reads `parentIds` and `tags` from the entry hash, then sets the new expiration on the entry key and on the entry's field in `entries`, in each tag hash, and in each parent's children hash, and rewrites the `expiresAt` field. With `null`, it removes those expirations instead. The Server then calls `publish()` with `updateValidity`. Reading and updating are separate commands, so a change made by another Server in between can be overwritten. This is part of the best-effort contract.

This walk is the only downward traversal performed by a write. Replacing an existing parent deletes its descendants instead.

### Reads, writes, and enumeration

The operations below follow the Storage contract: the Server decides what to do, and `ValkeyStorage` executes the commands for one entry at a time.

**Reads.** On a local miss the Server calls `get()`, which loads the entry hash; the Server then applies the common freshness rules. Without `withValue`, `ValkeyStorage` requests every field except `value`.

**Writes.** The Server performs these steps, each through one Storage call:

1. `get()` without the value, to read the previous metadata and preserve `createdAt`.
2. For a replacement, the protected deletion flow with reason `replace`, which calls `delete()` for the previous entry and each of its descendants.
3. `get()` without the value for each parent, to compute the bounded expiration.
4. `set()` with the complete entry.
5. `publish()` with `update`, or `create` when no previous entry was found.

Inside `set()`, `ValkeyStorage` writes the entry hash with its expiration, then the entry's field in `entries`, in each tag hash, and in each parent's children hash. These commands are pipelined but not atomic.

The distinction between `create` and `update` is best effort: two Servers writing the same new entry at the same time can both publish `create`.

**Enumeration.** A hash has no order and cannot be read by position, so `ValkeyStorage` reads the whole index and orders it by `updatedAt` itself, then applies the offset and limit of the requested batch.

- `list()` reads `entries`.
- `children()` reads the parent's children hash.
- `listByTags()` reads each tag hash involved and computes unions and intersections in the process.

Every batch of an iterator repeats this work, which is acceptable for a debugging-oriented operation.

`ValkeyStorage` checks that an entry still exists before including it. A field found in an index without its entry is an orphan, left by eviction or by an interrupted deletion, and is removed when encountered. The `expired` option has no effect, because Valkey has already removed expired entries.

### Deletion

The cascade runs in the Server, one level at a time, through the protected deletion flow. It is invoked for every descendant, so deletion policy is identical with and without a Storage. Traversal reads `entry:{<id>}:children` even when the parent entry is absent and shares one visited-identifier set.

For each entry, after its descendants, the Server calls `delete()` and then `publish()` with `delete`, unless the entry is the target of a replacement.

Inside `delete()`, `ValkeyStorage`:

1. Reads `parentIds` and `tags` from the entry hash.
2. Removes the entry's field from each tag hash, from each parent's children hash, and from `entries`.
3. Deletes the entry's two keys.

The entry keys are deleted last, so an interrupted deletion leaves the information needed to finish it. Index fields left behind by a crash expire with their original expiration or are removed as orphans.

### Events and local copies

Keeping local copies coherent is a separate layer with one job: telling the Server that an entry it holds locally is no longer valid. It reaches the Server through the Storage listener of the common contract, and has two implementations.

|                                 | Publish/subscribe      | Native client-side tracking |
| ------------------------------- | ---------------------- | --------------------------- |
| Who signals                     | The Server that writes | Valkey itself               |
| Writes and deletions by Memoria | Yes                    | Yes                         |
| Expiration and eviction         | No                     | Yes                         |
| Writes by other programs        | No                     | Yes                         |
| Availability                    | Everywhere             | Not everywhere              |

**Publish/subscribe is always active.** It also carries the typed events needed by `subscribe()`, which tracking cannot provide: tracking only says that a key changed, not whether it was a `create`, an `update`, an `updateValidity`, or a `delete`.

- Events travel on a single channel under the cache prefix.
- Every Server publishes the events of its own mutations: `create`, `update`, `updateValidity`, and `delete`.
- A message carries the event type, the entry identifier, the `source` of the mutation, and the identity of the publishing Server.
- A message from another Server is passed to the listener with its own type. The receiving Server drops its local copy of that entry, since the message does not carry the value, and delivers the event to its subscribed Clients. It ignores its own messages, never starts a cascade in response, and never republishes.

**Native tracking is added when available.** During `initialize()` the Server tries to enable it; if Valkey refuses, the Server uses publish/subscribe alone. The `tracking` option forces either behavior.

- Tracking uses broadcasting mode on the entry key prefix: Valkey signals every changed entry key of the cache, without remembering which keys each Server has read.
- A tracking signal is passed to the listener as `invalidate`. It drops the local copy of that entry and produces no event for Clients.
- **Requirement:** when tracking is supported, it must be supported and enabled on every node of the cluster. The Server does not handle a cluster where only some nodes support it.

The publish/subscribe implementation comes first; native tracking is a second implementation of the same layer.

During initialization, the Server subscribes before its local copy becomes usable, so no entry is cached locally while its changes could go unnoticed. Delivery is at most once: when the subscription connection is interrupted, the Storage emits `invalidate` with a `null` identifier and the Server clears its entire local copy before using it again.

Without native tracking, two situations are not detected, because nothing publishes a message for them:

- Valkey evicts a key under memory pressure. A local copy stays valid until its own expiration.
- A program other than Memoria writes to the cache keys.

Expiration needs no signal in either case: the Server knows the `expiresAt` of every entry it holds locally.

### Options

| Option              | Meaning                                                                                     |
| ------------------- | ------------------------------------------------------------------------------------------- |
| `prefix`            | Cache prefix for every key and the event channel; required, and must not contain `{` or `}` |
| Connection settings | Passed to the Valkey client                                                                 |
| `tracking`          | `auto` by default; `native` or `pubsub` to force one implementation                         |
| `serializer`        | Replacement for the default value serializer                                                |

### Failures

A failed Valkey command rejects the affected operation with `MEMORIA_STORAGE_ERROR`, retaining the underlying error as its cause. Missing entries and expired reads remain normal results.

Multi-step operations are not transactional. Whatever an interrupted operation leaves behind either expires by itself or is removed as an orphan when enumeration encounters it. The exception is a persistent entry, whose leftovers have no expiration and are removed only as orphans.

Clocks are local to each Server. Differences between hosts shift freshness and expiration accordingly.

### Application to undici-cache-redis version 2

[undici-cache-redis](https://github.com/platformatic/undici-cache-redis) currently provides an Undici response-cache store and a cache manager, including response variants, tag invalidation, and local tracking. Version 2 will be built on Memoria: a `Server` subclass holding the response policy, configured with `ValkeyStorage`, and a `Client` subclass exposing the Undici store and management interfaces.

Version 2 stores responses in a hierarchy of four levels: hostname, path, method, and variant. The first three are grouping entries with empty values; only variants hold responses.

```text
example.com
└── /user
    └── GET
        ├── variant A
        └── variant B
```

Grouping entries are written and expire, so that none is left behind once its last variant is gone. Each one expires at the latest expiration among its children:

- Before writing a variant, the adapter creates the grouping entries that are missing and, when the variant expires later than they do, extends them with `[kExtendValidity]()`, from hostname down to method. The order matters, because an entry cannot be extended beyond its parents.
- A persistent variant makes its three grouping entries persistent.
- The expiration of a grouping entry only grows. Deleting its longest-lived variant does not shorten it; the entry simply expires later than strictly needed.

Response-specific behavior stays in the specialization:

- It derives stable entry identifiers for the four levels from the request identity and the response variant, including the request header values selected by `Vary`.
- It stores response status, headers, body, and matching information in the entry value. Protocol freshness decisions are translated into the common freshness timestamps without moving response policy into Memoria.
- It maps response cache tags to entry tags. Tags remain selectors in the generic cache. Invalidation by tag, on update, on deletion, or on explicit request, is implemented in the Server subclass by listing the entries of a tag and deleting them.
- It uses the hierarchy for deletion through normal dependency traversal: deleting a method entry removes every variant of that request, and deleting a path or a hostname removes everything below it.
- Operations that would need several round trips from a Client, such as finding the variant matching a request, are custom message types handled in the Server.
- It adapts the streaming write interface to publish an entry only after the response has been accepted and its body completed within configured limits. Aborted or oversized writes must not expose a partial response as a valid entry.
- It implements management operations using entry, tag, and child enumeration, and uses common subscriptions for change events.

Version 1 invalidated the dependents of a response in three situations: when the response was updated, when it was deleted, and when it expired. Version 2 preserves the first two and drops the third.

- **Update and deletion.** The response has changed or has been removed, so what was derived from it is no longer valid. This behavior is preserved, through the protected deletion flow of the Server subclass.
- **Expiration.** Invalidating dependents here was wrong. An expired response has not changed; it has only reached the end of its own lifetime, which says nothing about the validity of what depends on it.

In practice, the expiration rule was covering for an application error: a derived entry had been given a longer expiration than the components that had generated it, and the rule removed it when one of them expired. Version 2 addresses the cause instead. Such an entry is declared as a child of its components, and the expiration bound guarantees that it never outlives them.

The version 2 adapter must preserve Undici's response matching, revalidation, and stream behavior at its boundary. The generic cache does not decide whether a response is cacheable or how a conditional request is performed.

The indexed layout is a new storage schema. Version 2 must use a separate prefix from an incompatible existing deployment unless an explicit migration is provided. Exact public adapter signatures and migration tooling belong to the undici-cache-redis version 2 implementation; this document specifies how its behavior maps to Memoria rather than claiming those interfaces already exist.

#### Optional: restoring invalidation on expiration

The rule dropped above can be restored for applications that rely on it, without any dedicated mechanism, by expressing the relation between responses through parents instead of tags.

A response that depends on another declares, as an additional parent, one variant of the response it depends on. In the following example the profile response depends on the user response:

```text
example.com
├── /user
│   └── GET
│       └── variant A          tags: user:1
└── /profile
    └── GET
        └── variant X          tags: user:1, profile:1
                               additional parent: variant A of GET /user
```

All three situations of version 1 then follow from the common rules:

- **Expiration.** The expiration bound limits the dependent to the expiration of that variant, so it never outlives it.
- **Update.** Writing that variant again is a replacement, which deletes its descendants. The other variants of the same response are not affected.
- **Deletion.** The normal dependency traversal removes the dependent.

Constraints:

- A cache tag identifies a resource, not a variant, so the cache cannot choose the parent variant by itself. The application chooses it; how it does so belongs to the implementation notes of version 2.
- A response never declares itself as a parent: its own tags are excluded from the mapping.
- Only the chosen variant governs the dependent. Updating or expiring another variant of the same response has no effect on it.
- If the chosen variant does not exist when the dependent is written, the dependent is not bounded until that variant is written.

Tags remain on the entries as selectors for management operations.
