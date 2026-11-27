# Memoria design

Memoria is a cache for Node.js in which entries can depend on each other. It is meant to be the single cache layer behind the caching features of the Platformatic stack: HTTP responses, Watt applications, and cached components.

## TL;DR

- **What it stores.** Entries: an identifier, a value, optional parents, optional tags, and an optional time to live.
- **What makes it different.** Entries form a hierarchy. Deleting or rewriting an entry deletes everything below it, and an entry never lives longer than its parents. Derived data cannot survive the data it was derived from.
- **How it is used.** Application code creates a `Cache` and calls its methods. That is the only class most code ever sees.
- **Where the data lives.** In a `Provider`. By default a Cache creates its own, in its own thread. To share one cache among the threads of a process, one thread exposes its Provider through a `Server`, and the Caches of the other threads connect to it.
- **Nothing is discovered or assumed.** A Cache is told explicitly what to use: its own Provider, a Provider it is given, a thread, or a message port.
- **How it is shared between processes.** Optionally, the Provider is given a Storage. The only one designed so far is Valkey. Valkey then holds the data and each Provider keeps a local copy of what it has used.
- **How it is customized.** By subclassing the Provider. undici-cache-redis version 2 does this.
- **Who uses it.** undici-cache-redis version 2, Watt, and cached components. See [Where it is used](#where-it-is-used).
- **What it promises.** Very little: it is a cache, not a database. See [What you can rely on](#what-you-can-rely-on).
- **What breaks.** Memoria is a new package, so nothing breaks in Memoria itself. The breaking changes are for users moving from undici-cache-redis version 1 to version 2, and they are listed in [Breaking changes](#breaking-changes).

The first part of this document, up to [Breaking changes](#breaking-changes), explains the design and is meant to be read from top to bottom. Everything after it is reference material for whoever implements or extends Memoria.

## Where it is used

Memoria is a generic library and knows nothing about its users. It is designed with three of them in mind.

- **HTTP responses.** [undici-cache-redis](https://github.com/platformatic/undici-cache-redis) version 2 is built on Memoria. It is described in [Application to undici-cache-redis version 2](#application-to-undici-cache-redis-version-2).
- **Watt.** Watt runs the applications of a runtime in separate threads of one process. Watt will create the cache, a Provider and a `Server`, in a dedicated thread: neither the main thread nor one of the application threads. Each application gets a Cache connected to it. All the applications then share one cache and, with a Storage, one set of connections to Valkey. Which thread hosts the cache is Watt's decision, which is why Memoria never assumes one.
- **Cached components.** Frameworks that cache rendered components, such as Next.js with Cache Components, need a store with expiration and invalidation by tag. Tags and parents cover both, so such a store can be built in the same way as the response cache: a Provider subclass with the framework's rules, and a Cache subclass with the interface the framework expects.

None of these integrations is specified here, except the first. This document defines what they are built on.

## Entries, parents, and tags

An entry is a value stored under an identifier chosen by the application. Two optional pieces of information describe how it relates to other entries:

- **Parents** are dependencies. "`profile:1` has parent `user:1`" means "`profile:1` was built from `user:1` and is worthless without it".
- **Tags** are labels. They are used to find entries, for example "every entry tagged `profiles`". They create no dependency.

```ts
await cache.set("user:1", user, { ttl: 60_000 });
await cache.set("profile:1", profile, {
  parentIds: ["user:1"],
  tags: ["profiles"],
});

await cache.delete("user:1"); // Also deletes profile:1.
```

![Parents, children and expiration](diagrams/dependencies.png)

Two rules follow from "a child is worthless without its parent":

1. **Deleting or rewriting an entry deletes all its descendants.** Rewriting counts because the old value, which the descendants were built from, is gone.
2. **An entry never expires after its parents.** If `user:1` expires at 10:00 and `profile:1` asks to live until 11:00, `profile:1` also expires at 10:00. This is called the expiration bound.

The second rule has a useful consequence: when an entry expires, its descendants have already expired or expire at the same moment by themselves. Nobody has to watch for expirations and clean up after them, which is what keeps the Valkey storage simple.

An entry can have several parents, and a parent does not need to exist: children can name a parent that is never written, and deleting that identifier still deletes them. This makes a parent usable as a plain group name.

## One cache, mounted where you want

Memoria is made of three pieces. Application code uses the first one only.

| Piece | Job | Who creates it |
| --- | --- | --- |
| `Cache` | Offers the methods that application code calls | The application |
| `Provider` | Holds the data and applies the rules | The Cache itself by default, or whoever sets up the process |
| `Server` | Makes a Provider reachable from other threads | Whoever sets up the process |

![One cache, mounted where you want](diagrams/topology.png)

**In one thread**, a Cache is all that is needed. It creates its own Provider and calls it directly:

```ts
const cache = new Cache({ ttl: 60_000 });
await cache.initialize();

await cache.set("a", value);
```

**Across threads**, one thread hosts the Provider and exposes it with a `Server`:

```ts
const provider = new Provider({ ttl: 60_000 });
await provider.initialize();

const server = new Server({ provider, name: "responses" });
await server.initialize();
```

Every other thread creates a Cache and tells it where the server is:

```ts
const cache = new Cache({ threadId: hostThreadId, name: "responses" });
await cache.initialize();

await cache.set("a", value);
```

The hosting thread does not need to go through the server. It can use the same Provider directly with `new Cache({ provider })`.

Three things are deliberate:

- **Code that uses a Cache does not change.** The methods are the same however the Cache is mounted, so the decision can be made by whoever sets up the process and changed later.
- **Nothing is found automatically.** A Cache never searches for a server and never assumes a thread. `initialize()` does what the constructor was told and nothing else. If the server is not there, it fails.
- **Whoever sets up the process owns the order.** The server must be running before the Caches that connect to it.

There is one difference that application code can notice. A Cache that calls its Provider directly exchanges values by reference, without copying them. A Cache that reaches its Provider through a server exchanges copies, because values cannot be shared between threads.

### Why client-server

Between threads, Memoria is a client-server system: one thread owns the data and the others send it requests. There are three ways to give several threads the same cache, and this is the reason for choosing that one.

| Approach | What it costs |
| --- | --- |
| Every thread keeps its own copy, and the copies are kept in sync | Every write is broadcast to every thread. Listing entries or deleting descendants means asking all threads and waiting for all of them, so the threads must also track who is alive. |
| All threads read and write one block of shared memory | It needs a native engine with its own locks and memory management, and a recovery plan for a thread that dies while holding a lock. Custom logic written in JavaScript cannot live there, and change events still need a separate transport. |
| One thread owns the data and the others send it messages | Every operation pays for a message in each direction, and the owner is a single point of failure for the process. |

Memoria uses the third. Its interesting operations span several entries: deleting descendants, bounding expirations, finding entries by tag. These are simple to write, and simple to get right, only where all the data and all the indexes are in one place. With a single owner:

- There are no copies to keep in sync inside a process.
- The rules run in exactly one place, the Provider, whether it is called directly or through a server.
- With a Storage, only the Provider connects to Valkey: one set of connections per process rather than one per thread.

The price is the one in the table: a round trip per operation, and a cache that disappears if the hosting thread stops.

## Sharing a cache across processes

A Provider alone covers one process. To share a cache between processes or hosts, the Provider is given a Storage:

```ts
const cache = new Cache({
  storage: new ValkeyStorage({ prefix: "responses" }),
});
```

![Sharing a cache across processes](diagrams/storage.png)

Nothing changes for application code. What changes is the Provider's role:

- **Valkey holds the cache.** The Provider's memory becomes a local copy of the entries it has read or written, so that repeated reads do not reach Valkey.
- **The rules still run in the Provider.** Valkey only stores and retrieves single entries. It never deletes descendants or computes an expiration.
- **Providers tell each other what changed.** After a write or a deletion, a Provider publishes an event. The other Providers drop their local copy of that entry and reload it on the next read.
- **Valkey removes expired entries by itself.** Because of the expiration bound nothing has to cascade, so no Provider watches for expirations.

## What you can rely on

Memoria is a cache, not a database. A hit is an optimization, a miss is always a normal answer, and the application must be able to rebuild any entry.

These properties hold:

- A read never returns an entry past its expiration, even when the entry has not been physically removed yet.
- When `await cache.set()` or `await cache.delete()` resolves, the listeners of that same Cache have already received the events of that operation.
- When `delete()` resolves, the descendants it found have been deleted too.

Everything else is best-effort. In particular:

| If you expect that... | What actually happens |
| --- | --- |
| Data survives a restart | Without a Storage it is lost with the Provider. With one, Valkey can still lose or evict it. |
| A rewrite is atomic | It is a sequence of steps. Between the deletion of the old entry and the write of the new one, a reader gets a miss. |
| Concurrent writes are isolated | The last one applied wins, and a concurrent deletion can remove an entry that was just written. |
| A listing is a consistent picture | Entries can be missed or repeated while the cache changes. |
| An entry disappears exactly when it expires | Reads stop returning it at that moment. Its removal, and the `expire` event, come some time later. |
| A value you get is your own copy | Only through a server. A Cache that calls its Provider directly returns the stored object itself, and changing it changes the cache. |
| All Caches see events in the same order | Each Cache has its own order. |
| Events from other processes arrive exactly once | They can be lost or repeated. |

## Breaking changes

Memoria is new, so it has no previous version to break. This section is for users of undici-cache-redis: version 2 is rebuilt on Memoria, and the following changes are visible when moving from version 1. Details are in [Application to undici-cache-redis version 2](#application-to-undici-cache-redis-version-2).

| Change | Impact | What to do |
| --- | --- | --- |
| A response that expires no longer invalidates the responses that depend on it | Applications that relied on this keep serving the dependent responses until they expire by themselves | Declare the dependency through parents, as described in [Optional: restoring invalidation on expiration](#optional-restoring-invalidation-on-expiration) |
| The data layout in Valkey is new | Version 2 cannot read what version 1 wrote | Use a different prefix. The cache starts empty; no migration tool is planned in this document |
| Valkey 9.0 or Redis 8.0 is required | Older servers cannot be used | Upgrade the server before upgrading the library |
| Node.js `>= 22.22.0` or `>= 24.6.0` is required to connect to a cache by thread id | On older runtimes a cache can be shared between threads only by passing a message port | Upgrade Node.js |
| The public interface is redefined on top of `Cache` | Class names and constructor options change | Follow the version 2 documentation; the exact interface is defined with its implementation |

Invalidation when a response is updated or deleted, including invalidation by tag, is not a breaking change: version 2 keeps it.

---

The rest of this document is reference material. It is organized by what the reader wants to do:

| To... | Read |
| --- | --- |
| Use the cache from application code | [Entries](#entries) and [Using the cache](#using-the-cache) |
| Set up a cache in a process | [Mounting a cache](#mounting-a-cache) |
| Add behavior of your own | [Extending Memoria](#extending-memoria) |
| Write a new Storage | [Storage](#storage) |
| Understand how data is kept in Valkey | [Valkey storage](#valkey-storage) |
| See how undici-cache-redis uses all of this | [Application to undici-cache-redis version 2](#application-to-undici-cache-redis-version-2) |

Two words are used throughout. A Cache is **local** when it calls a Provider directly, whether it created that Provider or was given it. A Cache is **remote** when it reaches a Provider in another thread through a `Server`.

## Entries

This is what the cache returns for an entry:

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

| Field | Meaning |
| --- | --- |
| `id` | The identifier chosen by the caller |
| `value` | The cached value |
| `parentIds` | The entries this one depends on |
| `tags` | The labels used to find it |
| `createdAt` | When the entry was first written. It survives rewrites |
| `updatedAt` | When the entry was last written. Listings are ordered by it |
| `staleAt` | When the entry becomes stale, or `null` |
| `expiresAt` | When the entry stops existing, or `null` |

All times are Unix timestamps in milliseconds. An entry with `staleAt` and `expiresAt` set to `null` never expires and is called persistent.

A value can be anything as long as the Cache is local. A value that travels between threads, or is written to a Storage, must be of a type that the structured clone algorithm supports.

A few details about parents and tags:

- Entry and parent identifiers must be non-empty. Identifiers, tags (including tag filters), and storage prefixes must be well-formed Unicode strings without `{`, `}`, or `::`. A single colon is allowed, as in `user:1`. An empty tag is valid; an empty prefix is not. Invalid names fail with `MEMORIA_INVALID_OPTIONS` before a write can replace existing data. These rules apply in memory, across worker threads, and when calling Valkey storage directly.

- Parents and tags are sets. Listing the same one twice changes nothing.
- An entry cannot be its own parent. If its identifier appears in its own `parentIds`, the Provider removes it.
- With several parents, deleting any one of them deletes the child, even when the others remain.
- Cycles among parents are accepted. The entries of a cycle limit each other's expiration, and rewriting or deleting one of them deletes the others.

## Using the cache

Application code uses the cache through a `Cache`. Every operation is asynchronous, also when the Cache is local.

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

`Cache` implements this interface in every arrangement described in [Mounting a cache](#mounting-a-cache).

### Time to live

An entry goes through up to three phases:

```text
written              staleAt              expiresAt
   |------ fresh ------|------ stale ------|   gone
           ttl                staleTtl
```

- While **fresh**, `get()` returns it.
- While **stale**, `get()` returns it only when called with `allowStale: true`. This lets an application keep serving an old value while it computes a new one.
- Once **expired**, no read returns it. The entry is physically removed some time later.

Both durations are in milliseconds and are given to `set()`. When `ttl` is omitted, the Provider's default is used. When `staleTtl` is omitted, the Provider's default is used, or zero. `staleTtl: 0` means there is no stale phase. `ttl: 0` means the entry is persistent, which is also what happens when neither the call nor the Provider sets a time to live.

### Reading

`get()` returns the entry, with its value and metadata. It returns `undefined` when the entry does not exist, has expired, or is stale and `allowStale` was not set.

### Listing

Three methods return several entries at once:

- `list()` returns every entry.
- `listByTags()` returns the entries matching a tag filter.
- `children()` returns the entries that name a given identifier as parent. With `recursive: true` it returns all descendants, each one once, without the starting identifier.

By default they return identifiers only. With `withValues: true` they return complete entries. Fresh and stale entries are both included. With `expired: true`, expired entries that have not been removed yet are included too.

A tag filter is a list. Its items are alternatives, and an item that is itself a list requires all of its tags:

```ts
cache.listByTags(["a", "b"]); // Entries with a or b.
cache.listByTags([["a", "b"]]); // Entries with both a and b.
```

An empty filter matches nothing, and so does an empty inner list.

Results are ordered by `updatedAt`, from the least recently written to the most recently written, so a rewritten entry moves to the end. The exception is recursive `children()`: each level is ordered, but the result as a whole is not.

Each method also has an iterator variant for large results. An iterator asks the Provider for one batch at a time, 10 entries by default, starting at `offset`. The Provider remembers nothing between batches, so an abandoned iteration leaves nothing to clean up. The cost is that every batch starts the search again and skips what was already returned. Iterating over everything is therefore more expensive than one listing.

Listing exists mainly for debugging and management. It is not a consistent picture of the cache: entries written or deleted while it runs can be missed or returned twice.

### Writing

`set()` writes an entry. It always replaces the entry completely: tags and parents that are not passed again are dropped.

Writing an identifier for the first time stores the entry and emits a `create` event. Writing an identifier that already exists is a rewrite, and it goes through more steps:

![set() on an existing entry](diagrams/replacement.png)

1. The Provider reads the metadata of the existing entry and keeps its `createdAt`.
2. It deletes the existing entry and all its descendants, and waits for that to complete.
3. It limits the new expiration to that of the entry's existing parents.
4. It writes the new value, metadata, and indexes.
5. It emits `update`.

Whether the event is `create` or `update` depends only on what the first step found.

A rewrite always deletes the descendants. There is no way to rewrite an entry and keep its children. An application that needs to change some data without invalidating what depends on it keeps that data in a separate entry and uses the parent only as a group name. The parent does not even need to be written.

A rewrite is not atomic. A reader can get a miss between the deletion and the new write. Among concurrent writes, the last one applied by the Provider wins, and a concurrent deletion can remove an entry that was just written.

### Deleting

`delete()` removes an entry and all its descendants, together with their parent and tag references. It is always recursive: a child that survives its deleted parent is exactly the outdated data that dependencies exist to prevent.

Deleting an identifier that does not exist is not an error, and it still deletes the entries that name that identifier as parent.

`delete()` is also how invalidation is done. There is no separate operation for it.

### The expiration bound

A parent limits the expiration of its descendants, so that nothing outlives what it depends on. When an entry is written, its `expiresAt` is the earliest among the one it asked for and the `expiresAt` of each parent that exists at that moment.

| Situation | Result |
| --- | --- |
| The parent is persistent | No limit |
| The parent does not exist yet | No limit for now |
| The entry is persistent and a parent expires | The entry expires with that parent |
| A parent is written for the first time and children already name it | The children are limited, and so are their own descendants. Entries that had no expiration can receive one |

Three things are worth knowing:

- Only `expiresAt` is limited. `staleAt` is left alone and can end up later than `expiresAt`, which is harmless because the entry is gone by then.
- The time to live that was originally asked for is not remembered, so a limit is never lifted later.
- The bound is best-effort. An entry written while its parent is changing can escape it, and then lives until its own expiration.

Because of the bound, expiration never cascades. When an entry expires, its descendants have already expired or expire at the same moment by themselves. Becoming stale deletes nothing either, and tags never spread an expiration.

### Changing an expiration

`updateValidity()` changes the `expiresAt` of an existing entry without rewriting it, and therefore without deleting its descendants. It takes a timestamp, or `null` for no expiration. Calling it for an entry that does not exist is not an error.

What happens depends on the direction:

- **Lowering** also lowers the descendants that would otherwise outlive the entry. A descendant that already expires early enough is left alone, and so is everything below it.
- **Raising** never goes beyond the entry's existing parents, and `null` is accepted only when all of them are persistent. Descendants are not touched: they keep the expiration they have.

`staleAt` and `updatedAt` do not change. Since `staleAt` stays where it was, extending an entry lengthens only its stale phase.

Every entry whose expiration actually changes emits `updateValidity`, including the descendants that were lowered.

### Capacity

`maxEntries` limits how many entries a Provider holds. By default there is no limit, and the application is responsible for estimating how much memory its entries need.

Nothing is evicted to make room. When the cache is full, `set()` for a new identifier fails with `MEMORIA_FULL`. Before failing, the Provider removes the entries that have expired but have not been cleaned up yet. Rewriting an existing entry always works, since it does not add to the count. Parents that are named but do not exist are not counted.

With a Storage this is different: see [Storage](#storage).

### Events

A Cache can be told when the cache changes:

```ts
export interface CacheEvent {
  type: "create" | "update" | "updateValidity" | "delete" | "expire";
  id: string;
  source: string;
}

export type CacheListener = (event: CacheEvent) => void;
export type Unsubscribe = () => void;
```

| Event | Emitted when |
| --- | --- |
| `create` | An entry was written and none existed with that identifier |
| `update` | An existing entry was rewritten |
| `updateValidity` | The expiration of an entry changed without a rewrite, on request or because of the bound |
| `delete` | An entry was deleted, directly or as a descendant |
| `expire` | An expired entry was removed. Only without a Storage |

One removal emits one event. Some cases are worth spelling out:

- A rewrite emits `delete` for each deleted descendant and then one `update` for the entry. The entry itself emits no `delete`.
- Each expired entry emits its own `expire`. Since expiration deletes no descendants, it emits no `delete`.
- An event is emitted when its own change has been applied. It does not mean that the whole cascade it belongs to has finished.

`source` says who caused the change. Every Cache and every Provider has an identity that is unique for its lifetime, available as `id`. A change requested by a Cache carries that Cache's identity, and an expiration carries the Provider's. A Cache also receives the events of its own changes. A listener that does not want them compares `event.source` with `cache.id`.

Events are information only. A receiver is never expected to delete anything in response: the operation that made the change has already taken care of the descendants.

Two things can be said about order:

- The events of a change reach a Cache before the answer to that change. When `await cache.set()` resolves, the listeners of that Cache have already seen the `create` or `update`.
- Across Caches there is no common order. Each one can see the same events at a different time.

## Mounting a cache

This part is for whoever sets up a process: how the three pieces are created, how they find each other, and what happens when one of them stops.

### Options

```ts
export interface ProviderOptions {
  ttl?: number;
  staleTtl?: number;
  maxEntries?: number;
  expirationResolution?: number;
  storage?: Storage;
}

export interface ServerOptions {
  provider: Provider;
  name?: string;
}

export interface CacheOptions extends ProviderOptions {
  provider?: Provider;
  threadId?: number;
  messagePort?: MessagePort;
  name?: string;
  connectTimeout?: number;
  requestTimeout?: number;
}
```

A Cache is created in one of four ways:

| Call | What the Cache uses | Kind |
| --- | --- | --- |
| `new Cache()` | A Provider that it creates for itself | Local |
| `new Cache({ provider })` | A Provider created by someone else, in the same thread | Local |
| `new Cache({ threadId })` | The server running in that thread | Remote |
| `new Cache({ messagePort })` | The server at the other end of that port | Remote |

`provider`, `threadId`, and `messagePort` exclude each other. Passing two of them fails with `MEMORIA_INVALID_OPTIONS`. So does passing an option that has no meaning for the chosen way:

| Option | Accepted with |
| --- | --- |
| `ttl`, `staleTtl`, `maxEntries`, `expirationResolution`, `storage` | `new Cache()` only. In every other case these belong to whoever created the Provider |
| `name` | `threadId` only |
| `connectTimeout`, `requestTimeout` | `threadId` and `messagePort` |

A Provider holds exactly one cache. A process that needs several caches creates several Providers. When they are shared between threads, each one gets its own server, and the servers of a thread are told apart by `name`, which defaults to `'default'` on both sides.

There is no default for `threadId`. Memoria never creates threads and never assumes where a server runs.

### Local and remote

The methods of a Cache behave the same in both cases, with these exceptions:

| | Local Cache | Remote Cache |
| --- | --- | --- |
| How a call reaches the Provider | A direct method call | A message to the server, and one back |
| Values | Passed by reference, of any type | Copied, and limited to what structured clone supports |
| Connection failures | Cannot happen. `onDisconnect` listeners are never called | The server can be missing, stop, or not answer |
| Errors | The original error object | An error rebuilt with the same code |
| `close()` | Closes the Provider only if the Cache created it | Closes only its own connection |

Passing values by reference means that a local Cache hands out the stored object itself. Code that changes a value returned by `get()`, or keeps changing an object after passing it to `set()`, changes what is in the cache. Code that must run unchanged with both kinds of Cache treats values as read-only.

### Connecting

A remote Cache connects during `initialize()`, in one attempt:

1. It creates a `MessageChannel` and sends one of its two ports and the cache name to the given thread with `postMessageToThread()`.
2. The server in that thread listens for the process `workerMessage` event. It accepts the messages with its own name and ignores the others.
3. Once the server has attached its request handler, it sends `plt.memoria.ready` on the received port. The Cache can now issue requests.

The result is a star: each remote Cache has one private channel to the server, and Caches never talk to each other.

There is no retry. `initialize()` fails with `MEMORIA_CONNECT_FAILED` when the message cannot be delivered, which is what happens when the thread does not exist or nothing listens there. It also fails when no answer arrives within `connectTimeout`. That is the case of a thread that listens for other reasons but has no server with that name, where the message would otherwise be ignored in silence.

With `messagePort` there is nothing to locate. Whoever sets up the process calls `server.connect()`, which returns a `MessagePort`, delivers it to the other thread in any way it likes, and passes it to the Cache. The server queues `plt.memoria.ready` when it attaches the port. The Cache waits for that confirmation without sending an opening message.

Connecting by `threadId` requires Node.js `>= 22.22.0 || >= 24.6.0`.

### Messages

Every message between a remote Cache and the server is a plain object with a `type`. A provider request carries an `id`, and its answer carries the same one. The request also carries the calling Cache's `id` as `source`, so the Provider can attribute events without the Server keeping a client identity for each port.

```ts
{ type: 'plt.memoria.get', id: 42, ...payload }     // Request.
{ type: 'plt.memoria.response', id: 42, result }    // Successful response.
{ type: 'plt.memoria.error', id: 42, error }        // Failed response.
{ type: 'plt.memoria.event', event }                // Event, without id.
```

The server is transport only. It passes each request to the Provider and sends back what the Provider returns. A request with a type that the Provider does not know fails with `MEMORIA_UNKNOWN_MESSAGE`.

When an error is copied between threads, its name, message, stack, and cause survive, but additional properties do not. Error messages therefore carry the error code explicitly, and the Cache rebuilds an error with the same code.

Events travel on the same channels. The server sends them only to the Caches that have listeners: a Cache tells the server when its first listener is added and when its last one is removed. No broadcast channel is involved. Since the events of a change and the answer to it travel on the same channel, in that order, the events always arrive first.

### Lifecycle

All three classes are started with `initialize()` and stopped with `close()`. One rule covers ownership: **whoever creates an object initializes it and closes it**. Nothing is initialized or closed on behalf of someone else, with the single exception of the Provider that a Cache creates for itself.

**Provider**

- `initialize()` starts removing expired entries. With a Storage, it also initializes the Storage.
- `close()` stops removing expired entries, completes the operations in progress, and closes the Storage. Caches and servers still using the Provider get `MEMORIA_CLOSED`.
- A Provider does not keep its thread alive.

**Server**

- `initialize()` starts accepting connections. The Provider must already be initialized, otherwise it fails with `MEMORIA_NOT_INITIALIZED`. So does a call to `server.connect()` before `initialize()` has completed.
- `close()` stops accepting requests, completes the operations in progress, and closes every channel. Connected Caches see a disconnection. The Provider is not closed.
- A server does not close when its last Cache disconnects. New Caches can still connect.
- A server keeps its thread alive until it is closed. Otherwise a worker that only hosts a cache would exit immediately.

**Cache**

- `initialize()` depends on how the Cache was created. With no reference, it creates and initializes its own Provider. With `provider`, it checks that the Provider is initialized and fails with `MEMORIA_NOT_INITIALIZED` otherwise. With `threadId` or `messagePort`, it connects.
- `close()` rejects new operations and waits for those in progress. Then it closes what it owns: its own Provider, or its own connection. A Provider that was passed in is left open.
- A Cache does not keep its thread alive. A connection holds the thread only while requests are pending, and a registered listener alone does not prevent the process from exiting.

**All three**

- `initialize()` must be awaited before any other operation. Concurrent calls share one promise, and calling it again after success does nothing. After a failure, `initialized` stays false and the call can be retried.
- `close()` can be called several times and always returns the same promise. A closed instance cannot be reopened. If `close()` is called while `initialize()` is still running, the two are coordinated so that nothing acquired in the meantime is left open.

### When something stops

These situations concern remote Caches. A local Cache has no connection to lose.

| What happens | Effect |
| --- | --- |
| The server stops, or its thread exits | The Cache notices the closed channel. Pending requests fail with `MEMORIA_DISCONNECTED`, disconnect listeners are called, and the Cache is closed for good: later operations fail with `MEMORIA_CLOSED` |
| A Cache stops, or its thread exits | The server notices the closed channel and forgets that Cache and its subscription. Changes already received from it are completed, cascades included, and their answers are discarded |
| An operation fails in the Provider | The server answers with an error, and the Cache call rejects with the same code |
| The server is alive but does not answer | The channel stays open, so requests would wait forever. `requestTimeout` optionally limits the wait and is off by default. A request that times out fails with `MEMORIA_TIMEOUT`, and its change may still have been applied |

There is no automatic reconnection. Without a Storage the data is lost with the hosting thread anyway, so the application creates a new Cache once a server is available again.

```ts
export type DisconnectListener = (error: Error) => void;
```

### Removing expired entries

This applies without a Storage. With one, the Storage removes expired entries by itself and the Provider runs no timer.

Reads refuse expired entries immediately. Physically removing them is a separate, later step, and works like this:

- The Provider keeps a single timer, set to the nearest expiration among its entries. It does not poll, and when no entry expires there is no timer at all.
- When the timer fires, the Provider removes a limited batch of expired entries and sets the timer again. If more entries are due, it continues on a later turn of the event loop, so that requests are not kept waiting.
- Before removing an entry, the Provider checks its metadata again, because the entry may have been renewed in the meantime.
- Only that entry is removed. Its descendants are not searched for: because of the expiration bound they are due at the same time or earlier, and are removed as entries of their own.

`expirationResolution`, in milliseconds, is the granularity of the timer. Expirations closer together than this are handled by the same firing, which avoids one timer per entry.

The consequence is that `expiresAt` is the earliest moment at which an entry can be removed, not the moment at which it is removed. Removal, and the `expire` event, can be late by `expirationResolution`, plus whatever delay a busy thread adds to its timers. That delay has no fixed limit.

Removal is best-effort and can be repeated safely. An entry renewed just after the check can still be removed.

## Extending Memoria

Behavior is customized by subclassing `Provider`. The rules live there and nowhere else. A Cache subclass can add methods, but it does not decide what the cache does, and the server is never subclassed for this purpose: it only carries messages.

### Overriding an operation

Each cache operation is a Provider method named by a symbol. The methods are `kInitialize`, `kClose`, `kGet`, `kSet`, `kDelete`, `kList`, `kListByTags`, `kChildren`, `kLimitValidity`, `kExtendValidity`, and `kPublish`. The helpers they rely on for rules, traversal, and data access can be overridden in the same way.

```ts
export const kGet = Symbol('plt.memoria.provider.get')

// Inside a Provider subclass:
[kGet] (id: string, options: GetOptions): Promise<Entry<T> | undefined> {
  return super[kGet](id, options)
}
```

Symbols are used as a convention for "protected": the methods are not part of the public interface, yet a subclass in another package can reach them. They are declared in the modules that own them and exported from the package entry points.

A few of these methods deserve a note:

- The listing methods receive the offset and the size of the requested batch.
- `[kPublish](event)` sees every event. Overriding it lets a subclass observe or extend what is published without needing a Cache.
- `[kLimitValidity](id, expiresAt, context)` and `[kExtendValidity](id, expiresAt)` are the two halves of `updateValidity()`, which picks one after comparing the requested expiration with the current one. A subclass can call them directly. Each does nothing when asked to move an expiration in the wrong direction. The Provider itself uses `[kLimitValidity]()` to apply the expiration bound when an entry is written.

### Adding an operation

A new operation is a new request type that a Cache subclass sends and a Provider subclass handles:

```ts
class ResponseCache extends Cache {
  findVariant(request) {
    return this[kRequest]("response-cache.find-variant", { request });
  }

  [kCreateProvider](options) {
    return new ResponseProvider(options);
  }
}

class ResponseProvider extends Provider {
  [kHandle](message, peer) {
    if (message.type === "response-cache.find-variant") {
      return this.#findVariant(message.request);
    }

    return super[kHandle](message, peer);
  }
}
```

The same code works for local and remote Caches, because `[kRequest]()` hides the difference: a local Cache calls the Provider's `[kHandle]()` directly, and a remote Cache sends a message that the server passes to the same method.

| Method                       | On                | Purpose                                                          |
| ---------------------------- | ----------------- | ---------------------------------------------------------------- |
| `[kRequest](type, payload)`  | `Cache`           | Sends a request to the Provider and resolves with its result     |
| `[kHandle](message, peer)`   | `Provider`        | Dispatches a request by type and returns its result              |
| `[kCreateProvider](options)` | `Cache`           | Creates the Provider that `new Cache()` uses when none is passed |
| `[kSerialize](message)`      | `Cache`, `Server` | Returns `{ message, transferList }` before a message is posted   |
| `[kDeserialize](message)`    | `Cache`, `Server` | Applied to every received message                                |

`[kSerialize]()` and `[kDeserialize]()` are used only between threads. A local Cache never calls them.

`[kCreateProvider]()` matters only for `new ResponseCache()`. When a Provider is shared between threads, whoever sets up the process creates the `ResponseProvider` itself and gives it to the server.

### Following dependencies

Operations that walk from an entry to its descendants share a small object, the traversal context:

```ts
export interface TraversalContext {
  visited: Set<string>
  target: string
  reason: 'delete' | 'replace' | 'expire' | 'limit' | 'children'
}

// Symbol method signatures inside Provider:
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

The operation that starts a walk creates the context once and passes it unchanged to every nested call.

- `target` is the identifier the walk started from.
- `visited` holds the identifiers already handled. A call for an identifier that is already there returns immediately. This is what makes a walk end when there are cycles, or several paths to the same entry.
- `reason` says why the walk is happening.

| Reason     | Started by                                   | Walks descendants                      |
| ---------- | -------------------------------------------- | -------------------------------------- |
| `delete`   | `delete()`                                   | Yes                                    |
| `replace`  | `set()` on an existing entry                 | Yes                                    |
| `expire`   | Removal of an expired entry, without Storage | No                                     |
| `limit`    | `[kLimitValidity]()`                         | Yes, while a descendant expires later  |
| `children` | `children()` with `recursive: true`          | Yes                                    |

`replace` behaves like `delete` with one difference: no `delete` event is emitted for `target`, because its rewrite is announced by `update`. Descendants still emit `delete`.

During `delete` and `replace`, each descendant goes through `[kDelete]()` again, so an override sees every entry. An override can also select more entries to delete, for example through `[kListByTags]()`, and walk them with the same context. This is how a subclass implements invalidation by tag. The Provider never has to compute a complete dependency graph when entries are written.

Deletion completes even when no Cache is listening for events.

## Storage

A Storage lets Providers in different processes share one cache. It is passed as an option rather than built as a Provider subclass, so any Storage works with any Provider subclass.

The division of work is simple: **the Provider decides, the Storage executes**. The Storage is asked to do one small thing to one entry at a time. It never reads parents, never walks descendants, and never applies a rule.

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

### What each method does

| Method | What the Storage does | What the Provider has already done, or does afterwards |
| --- | --- | --- |
| `get()` | Returns one entry, or `undefined`. Without `withValue` it returns metadata only and does not load the value | Decides whether the entry is fresh, stale, or expired |
| `set()` | Writes one complete entry and its index references | Has limited `expiresAt` and deleted the previous entry |
| `delete()` | Removes one entry and its index references. A missing entry is not an error | Calls it once for each entry of the cascade |
| `updateValidity()` | Sets the expiration of one entry and of its index references to the given value, whatever the current one is. `null` makes the entry persistent. Does nothing when the entry is missing | Has read the current expirations and decided whether to lower or raise, by how much, and on which descendants |
| `list()`, `listByTags()`, `children()` | Return one batch ordered by `updatedAt`: identifiers, or complete entries with `withValues`. `children()` returns direct children only, also for a parent that does not exist | Handles recursion |
| `publish()` | Forwards an event to the other Providers that share the cache | Calls it from `[kPublish]()` only for changes it made itself, never for events it received, so nothing is published twice |

The Provider initializes the Storage during its own `initialize()`, unless it is already initialized, and closes it during `close()`. A Storage operation that fails makes the Cache's operation fail with `MEMORIA_STORAGE_ERROR`.

Storage implementations are separate entry points of the package, and they load their driver with `await import()` during `initialize()`. Importing Memoria therefore never loads a driver. A driver that is not installed makes initialization fail with `MEMORIA_MISSING_DEPENDENCY`.

### What the Storage tells the Provider

The Provider registers a listener with `subscribe()`. It does so before initializing the Storage, so that it never keeps a local copy of an entry whose changes it could miss.

| Event | Meaning | What the Provider does |
| --- | --- | --- |
| `create`, `update`, `delete`, `updateValidity` | Another Provider made that change | Drops its local copy of the entry and passes the event to its Caches |
| `invalidate` | The local copy of an entry can no longer be trusted, and the Storage cannot say why. With a `null` identifier, this applies to the whole local copy | Drops the local copy and tells Caches nothing |

In both cases the Provider does not delete descendants and does not publish anything again. The Provider that made the change has already done that.

### How the Provider changes with a Storage

| Aspect | Without a Storage | With a Storage |
| --- | --- | --- |
| Where the cache is | In the Provider's memory | In the Storage. The Provider's memory is a local copy of the entries it has read or written |
| `get()` | From memory | From the local copy, then from the Storage on a local miss |
| Listing | From memory | Always from the Storage, because other processes write to it and the local copy is incomplete |
| Writes and deletions | In memory | In the Storage first, then in the local copy. Cascades still run in the Provider, entry by entry, exactly as without a Storage |
| `maxEntries` | Limits the cache; `set()` can fail with `MEMORIA_FULL` | Limits the local copy of this Provider only. A write always reaches the Storage and is simply not kept locally when there is no room. `MEMORIA_FULL` never happens |
| Expired entries | Removed by the Provider's timer, with an `expire` event | Removed by the Storage, with no timer and no `expire` event. Reads still refuse expired entries immediately |
| Events from other processes | There are none | Arrive through the listener, as described above |
| Values | Any type, for a local Cache | Must be serializable, also for a local Cache |
| Clocks | One clock | Each Provider uses its own. A difference between hosts shifts freshness and expiration by the same amount |

Several Providers in the same process can share a backend. Give each Provider its own Storage instance with the same prefix and connection settings. Each instance has its own listener and lifecycle, just as it would in a different process.

## Errors

Every error has a code that does not change between versions. The underlying failure, when there is one, is kept as `cause`.

| Code                            | Meaning                                                                      |
| ------------------------------- | ---------------------------------------------------------------------------- |
| `MEMORIA_INVALID_OPTIONS`       | Constructor options that exclude each other, or that do not apply            |
| `MEMORIA_NOT_INITIALIZED`       | Operation attempted before initialization completed                          |
| `MEMORIA_CLOSED`                | Operation attempted during or after closure                                  |
| `MEMORIA_INITIALIZATION_FAILED` | Initialization failed                                                        |
| `MEMORIA_CONNECT_FAILED`        | A remote Cache could not reach its server                                    |
| `MEMORIA_DISCONNECTED`          | The connection closed while a request was pending                            |
| `MEMORIA_TIMEOUT`               | A request exceeded `requestTimeout`                                          |
| `MEMORIA_UNKNOWN_MESSAGE`       | The Provider received a request type it does not handle                      |
| `MEMORIA_SERIALIZATION_FAILED`  | A message or value could not be serialized or cloned                         |
| `MEMORIA_FULL`                  | A new entry was rejected because `maxEntries` was reached, without a Storage |
| `MEMORIA_STORAGE_ERROR`         | A Storage operation failed                                                   |
| `MEMORIA_MISSING_DEPENDENCY`    | A Storage driver is not installed                                            |
| `MEMORIA_CLOSE_FAILED`          | Resource shutdown failed                                                     |

Some things are deliberately not errors: reading an entry that is missing or expired, and deleting something that does not exist.

After draining pending operations, `close()` attempts every owned cleanup step, including those for nested resources. It waits for all steps to settle. A single failure becomes the original `cause` of `MEMORIA_CLOSE_FAILED`; multiple failures become an `AggregateError` in `cause`, with its `errors` in cleanup order. Repeated calls return the same promise and do not rerun cleanup. The closed instance cannot be reopened. Background errors during expiration cleanup are reported with `process.emitWarning()` while the Provider is initialized.

## Future improvements

- **Native storage.** The Provider could keep entries and indexes in a local Rust/WebAssembly module, which would take less memory.
- **Serialized values.** Storing values already serialized would give their exact size, allow a limit in bytes, and move deserialization from the hosting thread to the remote Caches.
- **Indexed listing.** Data structures that can jump to a position would remove the cost of skipping the offset in every iterator batch.
- **Shortcuts for common setups.** The interface described here is deliberately explicit. Helpers that set up the usual arrangements in one call can be added on top of it later.

## Valkey storage

`ValkeyStorage` is the Storage that keeps a cache in Valkey. It follows the contract described in [Storage](#storage).

```ts
const provider = new Provider({
  storage: new ValkeyStorage({ prefix: "responses" }),
});
```

| Option              | Meaning                                                                                     |
| ------------------- | ------------------------------------------------------------------------------------------- |
| `prefix`            | Required non-empty cache namespace; follows the same naming rules as entry identifiers |
| Connection settings | Passed to the Valkey client                                                                 |
| `tracking`          | `auto` by default; `native` or `pubsub` to force one implementation                         |
| `serializer`        | Replacement for the default value serializer                                                |

Integration tests exercise standalone servers and a three-primary cluster. They cover operations across slots, subscription reconnects, native tracking, and fallback when tracking is denied.

### The main idea

Everything written to Valkey carries its own expiration, and Valkey deletes it when the time comes. No process watches for expirations: there is no index of expirations, no leader, and no timer on shared data.

This is possible because of the [expiration bound](#the-expiration-bound). An entry never expires after its parents, so when a parent's key expires, its descendants are already gone or go at the same moment. Nothing has to cascade.

It has these consequences:

- **No event on expiration.** No `expire` event is delivered, and no Provider code runs when an entry expires. In particular, no entry can be deleted by tag when another one expires.
- **Indexes clean themselves up.** Every reference to an entry in an index expires together with the entry, so nobody needs to know which tags an expired entry had.
- **Reads do not depend on Valkey's timing.** Every Provider checks the entry's own `expiresAt`, whenever Valkey physically removes the key.

### Requirements

The design assumes a Valkey server that the application can neither configure nor extend.

- **Valkey 9.0 or later, or Redis 8.0 or later.** These are the first versions with `HSETEX`, the command that writes hash fields together with their expiration.
- **Standalone or cluster mode.**

| Feature                      | Used           | Reason                                                                               |
| ---------------------------- | -------------- | ------------------------------------------------------------------------------------ |
| Hashes with field expiration | Yes            | Entries and indexes that clean themselves up                                         |
| Pipelines                    | Yes            | Fewer round trips; no transactional meaning                                          |
| Publish/subscribe            | Yes            | Change events between Providers                                                      |
| Client-side tracking         | When supported | Extra invalidation of local copies                                                   |
| Lua scripts and Functions    | No             | Not triggers, add operational constraints, and would move policy out of the Provider |
| Modules                      | No             | May not be installable                                                               |
| Keyspace notifications       | No             | Require server configuration and are not always available                            |
| Runtime configuration        | No             | `CONFIG` may be restricted                                                           |

The Valkey client is `iovalkey`, declared as an optional peer dependency. Applications that only use the in-memory cache never install or load it.

In standalone mode each `ValkeyStorage` owns one command connection and one subscription connection. In cluster mode the driver manages a pool for commands, and the storage opens a separate subscriber for each primary. Tracking redirects are node-local. The storage reconciles the subscribers when the slot map changes and disconnects them on close. Classic publications can arrive at every primary, so only one active subscriber forwards them; native tracking signals are processed on each primary.

### Keys

A cache uses four kinds of keys, all hashes:

| Key, after `<prefix>:v<V>:` | Content                           | Expiration                                |
| --------------------------- | --------------------------------- | ----------------------------------------- |
| `entry::{<id>}`             | Metadata and value of the entry   | The whole key, at the entry's `expiresAt` |
| `entry:children::{<id>}`    | One field per direct child        | Each field, at that child's `expiresAt`   |
| `tag::<tag>`                | One field per entry with that tag | Each field, at that entry's `expiresAt`   |
| `entries`                   | One field per entry               | Each field, at that entry's `expiresAt`   |

The first holds the entry. The other three are indexes: they answer "which entries are children of this one", "which entries have this tag", and "which entries exist". In an index, the field name is an entry identifier and the field value is that entry's `updatedAt`, which is what listings are ordered by.

Every key name, and the name of the event channel, has the form `<prefix>:v<V>:<rest>`. For example, the entry `user:1` is stored at `responses:v2:entry::{user:1}`, its children at `responses:v2:entry:children::{user:1}`, and the tag `group:1` at `responses:v2:tag::group:1`. The global index is `responses:v2:entries`. Version 2 starts with an empty cache and does not read, migrate, or delete version 1 keys.

- `<prefix>` is the cache namespace. Two caches with different prefixes on the same Valkey are completely independent.
- `v<V>` is the version of this layout. A future incompatible layout uses a new version, and so never reads or damages keys written by an older one. Two versions under the same prefix behave as two separate caches.

The entry hash has these fields:

| Field                    | Content                                          |
| ------------------------ | ------------------------------------------------ |
| `id`                     | Entry identifier                                 |
| `parentIds`              | JSON-encoded list                                |
| `tags`                   | JSON-encoded list                                |
| `createdAt`, `updatedAt` | Unix milliseconds                                |
| `staleAt`, `expiresAt`   | Unix milliseconds; absent for persistent entries |
| `value`                  | Serialized value                                 |

Values are serialized with the V8 serialization format, which supports the same types as structured cloning. The serializer can be replaced through an option.

The reasons behind this layout:

- **Metadata and value share one key**, so they are written, expired, and evicted together and can never disagree.
- **Children have their own key.** Listing them never transfers the parent's value, and the index can exist before its parent, or without it: children can name a parent that is never written.
- **Tags and parents are read from the entry itself**, so no per-entry reverse index is needed.
- **Indexes are hashes**, not sets or sorted sets, because only hash fields can expire one by one. They are written with `HSETEX`, and writing a field again replaces its expiration.
- **Persistent entries have no expiration** on their key or on their index fields. Only an explicit deletion removes them.
- **Names are stored verbatim.** `::` separates the key kind from its argument. Braces are reserved for the cluster hash tag. Index field names are the original identifiers, without quoting or encoding.

### Cluster mode

In cluster mode, Valkey decides where a key lives from the text between the first `{` and `}` of its name, called the hash tag. The hash tag used here is the entry identifier.

- The two keys of an entry, `entry::{<id>}` and `entry:children::{<id>}`, are stored on the same node. Different entries spread over the cluster.
- Each index is a single key, placed independently. A heavily used tag is one large key on one node, and every write of the cache touches `entries`. If that becomes a bottleneck, `entries` can later be split into several keys without changing the rest of the design.
- Every command addresses a single key, so no operation needs keys of different entries to be on the same node.
- A write touches several nodes: the entry, the hash of each of its tags, the children hash of each of its parents, and `entries`. These steps are not atomic.
- Events use classic publish/subscribe, which forwards each message to every node. Sharded publish/subscribe is a possible later optimization.

### What each operation does in Valkey

The Provider decides what to do, and `ValkeyStorage` runs the commands for one entry at a time.

**Reading.** On a local miss the Provider calls `get()`, which loads the entry hash. When the value is not needed, every field except `value` is requested.

**Writing.** The Provider performs these steps, each with one Storage call:

1. `get()` without the value, to learn whether the entry exists and keep its `createdAt`.
2. For a rewrite, `delete()` for the previous entry and for each of its descendants.
3. `get()` without the value for each parent, to compute the limited expiration.
4. `set()` with the complete entry.
5. `publish()` with `update`, or with `create` when the first step found nothing.

Inside `set()`, `ValkeyStorage` pipelines the commands for the entry hash and its key expiration. It issues a separate field update for `entries`, each tag hash, and each parent's children hash. These indexes may be on different cluster slots. The storage starts the pipeline and index writes concurrently and waits for them before reporting success. `updateValidity()` uses the same split. Neither operation is atomic: a failure can leave some changes applied.

The choice between `create` and `update` is best-effort: two Providers writing the same new entry at the same time can both publish `create`.

**Deleting.** The Provider walks the descendants one level at a time, reading `entry:children::{<id>}` even when the parent entry does not exist. For each entry, after its descendants, it calls `delete()` and then `publish()` with `delete`, except for the entry being rewritten.

Inside `delete()`, `ValkeyStorage`:

1. Reads `parentIds` and `tags` from the entry hash.
2. Removes the entry's field from each tag hash, from each parent's children hash, and from `entries`.
3. Deletes the entry's two keys.

The entry keys go last, so an interrupted deletion leaves behind the information needed to finish it.

**Changing an expiration.** Inside `updateValidity()`, `ValkeyStorage` reads `parentIds` and `tags` from the entry hash. It then sets the new expiration on the entry key and on the entry's field in `entries`, in each tag hash, and in each parent's children hash, and rewrites the `expiresAt` field. With `null`, it removes those expirations instead. The Provider then calls `publish()` with `updateValidity`. Reading and updating are separate commands, so a change made by another Provider in between can be overwritten.

**Applying the expiration bound.** When an entry is written, the limit comes from step 3 above. The other case is a parent written for the first time while children already name it. The Provider then lists the children, reads the `expiresAt` of each one, and calls `updateValidity()` only for those that expire later than the parent. It continues with the children of each child it changed. A child left unchanged is not explored further, since its descendants already expire early enough. This is the only time a write walks down the hierarchy.

**Listing.** A hash has no order and cannot be read by position. `ValkeyStorage` therefore reads the whole index, orders it by `updatedAt` itself, and then cuts out the requested batch.

- `list()` reads `entries`.
- `children()` reads the parent's children hash.
- `listByTags()` reads each tag hash involved and combines them in the process.

Every batch of an iterator repeats this work, which is acceptable for an operation meant for debugging and management.

Before returning an entry, `ValkeyStorage` checks that it still exists. A field found in an index without its entry is an orphan, left behind by an eviction or by an interrupted deletion, and is removed on the spot. The `expired` option has no effect, because Valkey has already removed expired entries.

### Keeping local copies up to date

Each Provider keeps a local copy of the entries it has used. When another Provider changes one of them, that copy must be dropped. Two mechanisms tell the Provider when to do it:

|                                 | Publish/subscribe        | Native client-side tracking |
| ------------------------------- | ------------------------ | --------------------------- |
| Who signals                     | The Provider that writes | Valkey itself               |
| Writes and deletions by Memoria | Yes                      | Yes                         |
| Expiration and eviction         | No                       | Yes                         |
| Writes by other programs        | No                       | Yes                         |
| Availability                    | Everywhere               | Not everywhere              |

**Publish/subscribe is always on.** It is also what carries the events that Caches receive, because it knows what kind of change happened. Tracking only knows that a key changed.

- Every Provider publishes the events of its own changes on a single channel under the cache prefix. A message carries the event type, the entry identifier, the `source` of the change, and the identity of the publishing Provider.
- A Provider that receives a message from another Provider drops its local copy of that entry, since the message does not contain the value, and passes the event to its Caches. It ignores its own messages.

**Native tracking is added when Valkey supports it.** During `initialize()` the Storage tries to turn it on. If Valkey refuses, publish/subscribe is used alone. The `tracking` option forces one or the other.

- Tracking broadcasts changes matching `<prefix>:v2:entry::{`. The receiver strips this exact prefix and the final `}` to recover the identifier. Changes to children and tag indexes do not match.
- A tracking signal reaches the Provider as `invalidate`: the local copy is dropped and Caches are told nothing. This is also what happens when a key expires, so expiration looks the same to Caches with and without tracking.
- When tracking is supported, it must be supported and turned on for every node of the cluster. A cluster where only some nodes support it is not handled.

With RESP2 the subscriber obtains its connection ID and enables `CLIENT TRACKING ON BCAST PREFIX … REDIRECT <id>` before subscribing to `__redis__:invalidate`. These notifications come from the server, not from Memoria's event publisher. On reconnect the subscriber obtains a new ID and restores its subscriptions.

Two limits are worth knowing:

- **Delivery is at most once.** When the subscription connection is interrupted, some events may have been missed. The Storage then emits `invalidate` with a `null` identifier, and the Provider empties its whole local copy before using it again.
- **Without native tracking, two changes go unnoticed**, because nobody publishes a message for them: Valkey evicting a key under memory pressure, and a program other than Memoria writing to the cache keys. A local copy then stays in use until its own expiration.

Expiration itself needs no signal: the Provider knows the `expiresAt` of every entry it holds locally.

### When something fails

A failed Valkey command makes the operation fail with `MEMORIA_STORAGE_ERROR`, with the underlying error as its cause.

Operations made of several commands are not transactional, so an interruption can leave pieces behind. They take care of themselves: they either expire, or are removed as orphans when a listing finds them. The one exception is a persistent entry, whose leftovers have no expiration and are removed only as orphans.

## Application to undici-cache-redis version 2

[undici-cache-redis](https://github.com/platformatic/undici-cache-redis) is a response cache for Undici backed by Valkey, with a cache manager, response variants, invalidation by tag, and local tracking. Version 2 will be built on Memoria:

- a `Provider` subclass that holds the rules about responses, configured with `ValkeyStorage`;
- a `Cache` subclass that exposes the Undici store and the management interface.

This section describes how the behavior of the library maps to Memoria. The public interface of version 2 and its migration tooling are defined with its implementation, not here.

### How responses are stored

Responses are stored in a hierarchy of four levels: hostname, path, method, and variant. Only variants hold responses. The first three are group entries with an empty value.

```text
example.com
└── /user
    └── GET
        ├── variant A
        └── variant B
```

The hierarchy gives deletion for free: deleting a method entry removes every variant of that request, and deleting a path or a hostname removes everything below it.

Group entries are real entries with an expiration, so that none is left behind when its last variant is gone. A group entry expires when the longest-lived of its children does:

- Before writing a variant, the adapter creates the group entries that are missing. When the variant expires later than they do, it extends them with `[kExtendValidity]()`, from hostname down to method. The order matters, because an entry cannot be extended beyond its parents.
- A persistent variant makes its three group entries persistent.
- The expiration of a group entry only grows. Deleting its longest-lived variant does not shorten it: the group entry just expires later than strictly needed.

### What the adapter is responsible for

Memoria does not know what an HTTP response is. Everything specific to responses lives in the two subclasses:

- **Identifiers.** They are derived, for all four levels, from the request and the response variant, including the request header values selected by `Vary`.
- **Values.** The entry value holds the response status, headers, body, and matching information. HTTP freshness is translated into `staleAt` and `expiresAt`.
- **Tags.** Response cache tags become entry tags. Invalidation by tag is implemented in the Provider subclass by listing the entries of a tag and deleting them. It happens on update, on deletion, and on explicit request.
- **Variant lookup.** Finding the variant that matches a request would take several round trips from a remote Cache, so it is a custom request handled in the Provider.
- **Streaming writes.** An entry is published only after the response has been accepted and its body has been received completely and within the configured limits. An aborted or oversized write never shows up as a valid entry.
- **Management.** The management operations are built on listing entries, tags, and children, and on the standard events.

Deciding whether a response can be cached, matching responses to requests, revalidation, and stream behavior remain Undici's rules, and the adapter must preserve them.

### What changes from version 1

**Invalidation on expiration is dropped.** Version 1 invalidated the responses that depended on a response in three situations: when that response was updated, when it was deleted, and when it expired. Version 2 keeps the first two.

Invalidating on expiration was wrong. A response that expires has not changed. It has reached the end of its own lifetime, and that says nothing about whether the responses depending on it are still valid.

In practice the old rule was covering for a mistake in the application: a derived response had been given a longer lifetime than the responses it was built from, and the rule removed it when one of them expired. Version 2 addresses the cause. The derived entry is declared as a child of what it is built from, and the expiration bound guarantees that it never outlives it.

**The layout in Valkey is new.** Version 2 must use a different prefix from an existing version 1 deployment, unless an explicit migration is provided.

### Optional: restoring invalidation on expiration

An application that relies on the dropped rule can get it back without any dedicated mechanism, by expressing the dependency with a parent instead of a tag.

A response that depends on another one declares, as an additional parent, one variant of that other response. Here the profile response depends on the user response:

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

The three situations of version 1 then follow from the ordinary rules:

| When variant A... | Variant X... | Because |
| --- | --- | --- |
| Expires | Has expired too | The expiration bound limits it to the expiration of variant A |
| Is written again | Is deleted | A rewrite deletes the descendants |
| Is deleted | Is deleted | A deletion deletes the descendants |

There are limits to this approach:

- **The application chooses the variant.** A cache tag names a resource, not a variant, so the cache cannot pick the parent by itself. How the application chooses belongs to the implementation notes of version 2.
- **Only the chosen variant counts.** Updating or expiring another variant of the same response has no effect on the dependent one.
- **The parent must exist for the bound to apply.** If the chosen variant does not exist when the dependent response is written, the dependent response is not limited until that variant is written.
- **A response never declares itself as a parent.** Its own tags are excluded from the mapping.

Tags stay on the entries and keep working as selectors for management operations.
