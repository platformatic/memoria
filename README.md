# Memoria

A cache for Node.js that tracks dependencies between entries. When you update or delete an entry, Memoria removes cached results that depend on it.

Use it for data such as user profiles, rendered pages, or computed results that need to be invalidated together. Start with an in-memory cache, share it between worker threads, or use Valkey/Redis across processes.

## Install

```sh
pnpm add @platformatic/memoria
```

## Your first cache

```js
import { createCache } from '@platformatic/memoria'

const cache = createCache({ ttl: 60_000 })

try {
  await cache.set('user:1', { name: 'Ada' })

  const entry = await cache.get('user:1')
  console.log(entry?.value) // { name: 'Ada' }

  await cache.delete('user:1')
  console.log(await cache.get('user:1')) // undefined
} finally {
  await cache.close()
}
```

The cache is ready as soon as you create it. `get()` returns an entry containing your `value` and metadata, or `undefined` when the entry is missing or expired. Close the cache when your application shuts down.

Examples use JavaScript ES modules. TypeScript declarations are included.

## Common operations

| Method                          | What it does                                                                                                                                               |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `get(id)`                       | Returns an entry, or `undefined` if missing or expired. Read your data from `entry.value`.                                                                 |
| `set(id, value, options)`       | Creates or replaces an entry and invalidates its descendants.                                                                                              |
| `delete(id)`                    | Removes an entry and its descendants. Deleting a missing ID is safe.                                                                                       |
| `updateValidity(id, expiresAt)` | Changes expiration without replacing the value. Accepts an absolute Unix timestamp in milliseconds, or `null` for no expiration, subject to parent bounds. |
| `list()`                        | Returns all entry IDs.                                                                                                                                     |
| `listByTags(tags)`              | Returns IDs matching a tag filter.                                                                                                                         |
| `children(id)`                  | Returns direct child IDs; add `{ recursive: true }` for all descendants.                                                                                   |
| `subscribe(listener)`           | Observes changes and returns a function to unsubscribe.                                                                                                    |
| `close()`                       | Releases the cache's owned resources.                                                                                                                      |

Entries also include their ID, tags, parent IDs, creation and update timestamps, and freshness and expiration deadlines. See the [API reference](docs/reference.md#entries-and-names) for the full entry format.

## Invalidate related data

Suppose a cached profile is built from a user record. Declare that dependency with `parentIds`:

```js
await cache.set('user:1', { name: 'Ada' })
await cache.set('profile:1', { displayName: 'Ada' }, { parentIds: ['user:1'] })

// Updating the user removes the profile built from the old record.
await cache.set('user:1', { name: 'Ada Lovelace' })
console.log(await cache.get('profile:1')) // undefined
```

Deleting the user also removes the profile. Dependencies can span several levels: a cached page that depends on the profile is removed too. Your application rebuilds those values when it next needs them.

An entry can depend on more than one parent. It cannot expire later than an existing parent. Expiration itself does not trigger recursive deletion.

You can inspect those relationships too:

```js
await cache.set('profile:1', { displayName: 'Ada Lovelace' }, { parentIds: ['user:1'] })
await cache.set('page:1', '<h1>Ada Lovelace</h1>', { parentIds: ['profile:1'] })

console.log(await cache.children('user:1')) // ['profile:1']
console.log(await cache.children('user:1', { recursive: true })) // ['profile:1', 'page:1']
```

## Set expiration

Durations are in milliseconds. Set a default when creating the cache, or override it for an individual entry:

```js
const cache = createCache({ ttl: 60_000 })

await cache.set('short-lived', 'hello', { ttl: 5_000 })
await cache.set('persistent', 'hello', { ttl: 0 })
```

Entries do not expire by default. `ttl: 0` disables an entry's own expiration, but a parent's expiration can still shorten its lifetime.

To keep a value available for an additional stale period:

```js
await cache.set('weather:london', { temperature: 18 }, { ttl: 60_000, staleTtl: 30_000 })

// Normal reads stop returning the entry after 60 seconds.
// This read can return it for up to 90 seconds.
const entry = await cache.get('weather:london', { allowStale: true })
```

Memoria does not refresh stale values automatically.

### In-memory cache options

Pass these options to `createCache()`:

| Option                 | Default   | Purpose                                                                                              |
| ---------------------- | --------- | ---------------------------------------------------------------------------------------------------- |
| `ttl`                  | `0`       | How long entries remain fresh, in milliseconds; `0` means no expiration.                             |
| `staleTtl`             | `0`       | Additional time during which stale reads are allowed.                                                |
| `maxEntries`           | Unlimited | Maximum entry count. New IDs fail with `MEMORIA_FULL` when expired entries cannot free enough space. |
| `expirationResolution` | `1`       | Granularity of expiration cleanup, in milliseconds.                                                  |

For example, `createCache({ ttl: 60_000, maxEntries: 10_000 })` sets a one-minute default lifetime and a 10,000-entry capacity. Reaching capacity does not evict live entries automatically.

## Find entries with tags

Tags group entries for lookup without creating dependencies:

```js
await cache.set('user:1', { name: 'Ada' }, { tags: ['users', 'active'] })
await cache.set('user:2', { name: 'Grace' }, { tags: ['users'] })

console.log(await cache.listByTags(['users'])) // ['user:1', 'user:2']
console.log(await cache.listByTags([['users', 'active']])) // ['user:1']
```

A flat list of tags matches any of them. Tags inside a nested array must all match.

Use `list()` to list all IDs, or request entries with their values:

```js
for await (const entry of cache.listByTagsIterator(['users'], { withValues: true })) {
  console.log(entry.id, entry.value)
}
```

`list()`, `listByTags()`, and `children()` accept `{ withValues: true }` to return complete entries instead of IDs. Each also has an iterator counterpart: `listIterator()`, `listByTagsIterator()`, and `childrenIterator()`.

Results are ordered by last update, oldest first; recursive child listings order each level separately. Iterators fetch pages on demand and accept `batchSize` and `offset`. Concurrent writes can cause skipped or repeated results.

## Observe changes

```js
const unsubscribe = cache.subscribe(event => {
  console.log(event.type, event.id)
})

await cache.set('user:3', { name: 'Katherine' }) // create
await cache.delete('user:3') // delete

unsubscribe()
```

Events include `create`, `update`, `delete`, `updateValidity`, and in-memory `expire` notifications. A rewrite emits deletion events for removed descendants too. Your listener does not need to repeat invalidation.

Listener failures are reported as process warnings without stopping cache operations. Asynchronous listeners are not awaited. See [events](docs/reference.md#events) for delivery guarantees.

## Share a cache

- **In one thread:** use `createCache()` as shown above. No external service is needed.
- **Between worker threads:** host a shared cache with `createWorkerServer()` and connect with `createWorkerCache()`. See the [worker setup guide](docs/reference.md#providers-and-workers).
- **Across processes or hosts:** use the [Valkey/Redis provider](packages/memoria-providers-valkey/README.md), which supports Valkey 9+ and Redis 8+ in standalone or cluster mode.

### Worker threads

Start a server in the thread that owns the cache. Pass its thread ID to the workers after the server is ready:

```js
// main.js
import { once } from 'node:events'
import { Worker, threadId } from 'node:worker_threads'
import { createWorkerServer } from '@platformatic/memoria'

const server = await createWorkerServer({ name: 'shared' })
try {
  const worker = new Worker(new URL('./worker.js', import.meta.url), {
    workerData: { hostThreadId: threadId }
  })
  await once(worker, 'exit')
} finally {
  await server.close()
}
```

```js
// worker.js
import { workerData } from 'node:worker_threads'
import { createWorkerCache } from '@platformatic/memoria'

const cache = await createWorkerCache({ threadId: workerData.hostThreadId, name: 'shared' })
try {
  await cache.set('worker:status', 'ready')
  console.log((await cache.get('worker:status'))?.value)
} finally {
  await cache.close()
}
```

Workers connected to the same server share entries and change events. Values crossing threads must support structured clone. Closing a worker cache disconnects that client without closing the server's cache.

Thread-ID connections require Node.js 22.22+ on the 22.x line or 24.6+ on the 24.x line. See the [worker reference](docs/reference.md#providers-and-workers) for supplied message ports and timeout options.

### Valkey and Redis

Install the additional provider package:

```sh
pnpm add @platformatic/memoria-providers-valkey
```

```js
import { createCache } from '@platformatic/memoria'
import { createValkeyProvider } from '@platformatic/memoria-providers-valkey'

const provider = await createValkeyProvider({
  prefix: 'responses',
  connection: { host: '127.0.0.1', port: 6379 },
  ttl: 60_000
})
const cache = createCache({ provider, ownsProvider: true })

try {
  await cache.set('user:1', { name: 'Ada' })
} finally {
  await cache.close()
}
```

The cache methods stay the same. Configure storage options such as the default TTL on the provider. `ownsProvider: true` makes closing this cache close the supplied provider too; supplied providers are otherwise borrowed and must be closed separately.

For a mixed worker-thread and Valkey/Redis setup, use `createValkeyServer()` to host a Valkey provider in one thread:

```js
import { createValkeyServer } from '@platformatic/memoria-providers-valkey'

const server = await createValkeyServer({
  name: 'responses',
  prefix: 'responses',
  connection: { host: '127.0.0.1', port: 6379 }
})
```

Workers connect with `createWorkerCache({ threadId: hostThreadId, name: 'responses' })` as in the worker example above. They share the server's provider, while Valkey/Redis stores the data across processes or hosts. Call `await server.close()` during shutdown; it also closes the provider created by the server.

See the [provider guide](packages/memoria-providers-valkey/README.md) for cluster setup, ACL requirements, local copies, and invalidation tracking.

## Handle errors

Cache operations reject on failure. Check `error.code` rather than matching message text:

```js
try {
  await cache.set('user:4', { name: 'Dorothy' })
} catch (error) {
  if (error.code === 'MEMORIA_FULL') {
    console.warn('The cache is full.')
  } else {
    throw error
  }
}
```

Other common codes include `MEMORIA_INVALID_OPTIONS` for invalid input and `MEMORIA_CLOSED` for operations after shutdown. Backend failures preserve their underlying `cause`. See the [error reference](docs/reference.md#errors) for the complete core list.

## Things to know

- Replacing an entry replaces its tags and parent dependencies too. Include them again if they should remain.
- In-memory values are stored by reference. Mutating a returned object changes the cached value; use `set()` when you need dependent entries to be invalidated.
- IDs must be non-empty. IDs and tags must be well-formed Unicode without `{`, `}`, or `::`; single colons are allowed.
- Concurrent changes are not isolated, and multi-step operations are not rolled back on failure. See the [API reference](docs/reference.md) for ordering and pagination guarantees.

## Documentation

- [API reference](docs/reference.md): methods, options, events, errors, lifecycle, workers, and custom providers.
- [Valkey/Redis](packages/memoria-providers-valkey/README.md): installation, connections, tracking, and backend limitations.
- [Design](docs/design.md): dependency semantics and implementation decisions.
- [Development](docs/development.md): building, testing, and coverage.

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for setup instructions, tests, coverage requirements, and DCO sign-off.

## License

Copyright © 2026 Platformatic.

Licensed under the [Apache License, Version 2.0](LICENSE.md).
