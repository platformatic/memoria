# Memoria

A cache for Node.js that tracks dependencies between entries. When you update or delete an entry, Memoria removes cached results that depend on it.

Use it for data such as user profiles, rendered pages, or computed results that need to be invalidated together. Start with an in-memory cache, share it between worker threads, or use Valkey/Redis across processes.

**Packages:** [Core API and worker threads](packages/memoria/README.md) · [Valkey/Redis API](packages/memoria-valkey/README.md) · [Design](docs/design.md).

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

`MemoryCache`, `WorkerCache`, and `ValkeyCache` implement the same `Cache<T>` interface. `createCache()` and `createMemoryCache()` create an in-memory cache. Each implementation is used directly, with no additional wrapper.

Use ordinary JavaScript objects, arrays, and primitive values. Do not rely on custom prototypes, methods, or getters surviving serialization. Getters can be evaluated into ordinary properties; functions are not supported. This portability contract applies to both memory and Valkey, although memory alone stores values by reference. Worker values must support structured clone; Valkey values must support the configured serializer, which defaults to MessagePack.

## Validate cached values

Pass an optional `schema` implementing [Standard Schema v1](https://standardschema.dev/). TypeScript checks the schema contract and infers the cache's value type. Without a schema, Memoria does not perform runtime value validation.

Memoria depends only on the Standard Schema contract, not on any validator implementation. The libraries below are application examples; install your chosen library in your application.

The same `schema` option is available on `new MemoryCache<T>()`, `createMemoryCache()`, `createWorkerCache()`, and `createValkeyCache()`.

### Zod

[Zod 4](https://zod.dev/) implements Standard Schema directly:

```sh
pnpm add zod
```

```ts
import { z } from 'zod'
import { createCache } from '@platformatic/memoria'

const userSchema = z.object({
  name: z.string(),
  age: z.number().int().nonnegative()
})

type User = z.infer<typeof userSchema>
const cache = createCache({ schema: userSchema })
// Equivalent value type: Cache<User>.

await cache.set('user:1', { name: 'Ada', age: 36 })
const entry = await cache.get('user:1')
console.log(entry?.value.name)

await cache.close()
```

`z.infer` derives a TypeScript type from the schema: there is no separate interface to keep in sync.

### Valibot

[Valibot 1](https://valibot.dev/) also implements Standard Schema directly:

```sh
pnpm add valibot
```

```ts
import * as v from 'valibot'
import { createCache } from '@platformatic/memoria'

const userSchema = v.object({ name: v.string(), age: v.number() })
type User = v.InferOutput<typeof userSchema>
const cache = createCache({ schema: userSchema })
await cache.close()
```

### TypeBox

[TypeBox](https://github.com/sinclairzx81/typebox) does not implement Standard Schema directly. The integration depends on the TypeBox version.

#### TypeBox 0.34 with TypeMap

[`@sinclair/typemap`](https://github.com/sinclairzx81/typemap#compile) provides `Compile()`, whose validator implements Standard Schema. No handwritten adapter is needed:

```ts
import { Type, type Static } from '@sinclair/typebox'
import { Compile } from '@sinclair/typemap'
import { createCache } from '@platformatic/memoria'

const userSchema = Type.Object({
  name: Type.String(),
  age: Type.Integer({ minimum: 0 })
})
type User = Static<typeof userSchema>
await using cache = createCache({ schema: Compile(userSchema) })
await cache.set('user:1', { name: 'Ada', age: 36 })
```

This is a legacy integration: `@sinclair/typemap` 0.10.1 is deprecated and declares peers for `@sinclair/typebox` 0.34, Zod 3, and Valibot 1. It does not declare support for the newer `typebox` 1.x package. For an existing application on those versions, install the matching packages:

```sh
pnpm add @sinclair/typebox@^0.34 @sinclair/typemap@0.10.1 zod@^3 valibot@^1
```

#### TypeBox 1.x

For the newer `typebox` package, compile the schema once and adapt its validator in your application:

```sh
pnpm add typebox
```

```ts
import Type from 'typebox'
import Compile from 'typebox/compile'
import { createCache } from '@platformatic/memoria'

const userSchema = Type.Object({
  name: Type.String(),
  age: Type.Integer({ minimum: 0 })
})
type User = Type.Static<typeof userSchema>
const validator = Compile(userSchema)
const schema = {
  '~standard': {
    version: 1 as const,
    vendor: 'typebox',
    validate (value: unknown) {
      if (validator.Check(value)) {
        return { value }
      }

      return {
        issues: validator.Errors(value).map(error => ({ message: error.message }))
      }
    }
  }
}

await using cache = createCache({ schema })
await cache.set('user:1', { name: 'Ada', age: 36 })
```

Pass the Standard Schema adapter, not the raw TypeBox schema or compiled validator. This example checks values without transforming them.

### ArkType

[ArkType 2](https://arktype.io/) implements Standard Schema directly. Pass the schema as `schema` and infer its TypeScript value type with `typeof userSchema.infer`.

```sh
pnpm add arktype
```

### Effect Schema

[Effect Schema](https://effect.website/docs/schema/standard-schema/) provides a Standard Schema adapter. Pass the adapted schema, not the original Effect schema, to Memoria. Use the schema's inferred TypeScript type and keep its input and output types compatible.

```sh
pnpm add effect
```

### Ajv / JSON Schema

[Ajv](https://ajv.js.org/) validates JSON Schema, which does not implement Standard Schema by itself. Compile the JSON Schema in your application and expose validation results through a Standard Schema adapter, returning `{ value }` on success or `{ issues }` on failure.

```sh
pnpm add ajv
```

A raw JSON Schema object or Ajv validation function cannot be passed directly as `schema`. Type inference depends on the JSON Schema types and adapter used by the application.

### Generate a schema from existing TypeScript types

If you already maintain TypeScript models, generate the runtime schema during your build with tools such as [ts-to-zod](https://github.com/fabien0102/ts-to-zod):

```ts
// src/models.ts
export interface User {
  name: string
  age: number
}
```

```sh
pnpm add zod
pnpm add -D ts-to-zod
pnpm exec ts-to-zod src/models.ts src/models.schema.ts
```

```ts
import { createCache } from '@platformatic/memoria'
import { userSchema } from './models.schema.js'

const cache = createCache({ schema: userSchema })
await cache.close()
```

Run generation again when the models change, and include it in your build or CI checks. Generators do not support every TypeScript construct. Constraints such as “integer”, “non-negative”, or “email” cannot be inferred from `number` or `string` alone; add supported annotations or define them in the schema.

Other tools, such as [ts-json-schema-generator](https://github.com/vega/ts-json-schema-generator) and [typescript-json-schema](https://github.com/YousefED/typescript-json-schema), generate JSON Schema instead. Validate it with Ajv or another JSON Schema validator and expose that validator through a Standard Schema adapter.

These are application build tools. Memoria cannot recover a runtime schema from `createCache<User>()` alone, because TypeScript types are erased.

### Validation behavior

Schemas run before `set()` changes data or invalidates descendants, and whenever an entry value is read, including internal cache hits, `withValues` listings, and iterator pages. Invalid values reject with `MEMORIA_VALIDATION_FAILED`; validation issues or the original validator exception are available in `error.cause`.

The schema validates `entry.value`, not entry metadata. ID-only listings, deletion, and expiration metadata changes do not validate values. Synchronous and asynchronous validators are supported. Configure worker schemas in the thread where they run: schema objects are not transferred between threads. To protect all clients, configure the cache hosted by the worker server; a client schema additionally validates values before sending them and after receiving them.

The schema's returned value is stored or returned. Use schemas whose input and output types match the cache value type and whose transformations are idempotent, such as trimming whitespace. Type-changing transforms are rejected by TypeScript. Validation can run more than once when composing caches, so avoid side effects.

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
| `close()`                       | Releases the cache's owned resources.                                                                                                                      |

Entries also include their ID, tags, parent IDs, creation and update timestamps, and freshness and expiration deadlines. See the [API reference](packages/memoria/README.md#entries-and-names) for the full entry format.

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

Results are ordered by last update, oldest first; recursive child listings order each level separately. Array methods accept `offset` and `limit`. Iterators fetch pages on demand and accept `batchSize` and `offset`. Concurrent writes can cause skipped or repeated results.

## Share a cache

- **In one thread:** use `createCache()` as shown above. No external service is needed.
- **Between worker threads:** host a shared cache with `createWorkerServer()` and connect with `createWorkerCache()`. See the [worker setup guide](packages/memoria/README.md#workers).
- **Across processes or hosts:** use the [Valkey/Redis cache](packages/memoria-valkey/README.md), which supports Valkey 9+ and Redis 8+ in standalone or cluster mode.

### Worker threads

Hosting a server uses the thread-level `process.on('workerMessage')` hook behind Node.js `postMessageToThread`. Memoria adds its own listener, routes connection messages by server name, and removes that listener on closure; it does not replace other listeners. Use distinct server names in the same thread, and do not remove all listeners from this shared hook.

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
  const entry = await cache.get('worker:status')
  console.log(entry?.value)
} finally {
  await cache.close()
}
```

Workers connected to the same server share entries. Values crossing threads must support structured clone. Closing a worker cache disconnects that client without closing the server's cache.

Thread-ID connections require Node.js 22.22+ on the 22.x line or 24.6+ on the 24.x line. See the [worker reference](packages/memoria/README.md#workers) for supplied message ports and timeout options.

### Valkey and Redis

Install the Valkey cache package:

```sh
pnpm add @platformatic/memoria-valkey
```

```js
import { createValkeyCache } from '@platformatic/memoria-valkey'

const cache = await createValkeyCache({
  prefix: 'responses',
  connection: { host: '127.0.0.1', port: 6379 },
  ttl: 60_000
})

try {
  await cache.set('user:1', { name: 'Ada' })
} finally {
  await cache.close()
}
```

The cache methods stay the same. Configure defaults such as TTL directly on `createValkeyCache()`. By default it creates and owns an in-memory cache for internal copies. Closing it releases its connections and that cache.

To compose a different internal cache, pass any `Cache<Entry<T>>` implementation:

```js
import { createMemoryCache } from '@platformatic/memoria'
import { createValkeyCache } from '@platformatic/memoria-valkey'

const internal = createMemoryCache({ maxEntries: 1_000 })
const cache = await createValkeyCache({
  prefix: 'responses',
  cache: internal,
  closeCache: true
})
```

Ownership follows the worker server rules: an implicit cache is always owned; a supplied cache is borrowed unless `closeCache: true`. `maxEntries` and `expirationResolution` on `createValkeyCache()` configure only the implicit memory cache.

For a mixed worker-thread and Valkey/Redis setup, explicitly compose a worker server with a Valkey cache:

```js
import { createWorkerServer } from '@platformatic/memoria'
import { createValkeyCache } from '@platformatic/memoria-valkey'

const cache = await createValkeyCache({
  prefix: 'responses',
  connection: { host: '127.0.0.1', port: 6379 }
})
const server = await createWorkerServer({
  name: 'responses',
  cache,
  closeCache: true
})
```

Workers connect with `createWorkerCache({ threadId: hostThreadId, name: 'responses' })` as in the worker example above. They share the server's cache, while Valkey/Redis stores the data across processes or hosts. Call `await server.close()` during shutdown; `closeCache: true` also closes the supplied Valkey cache, including on server setup failure.

See the [Valkey guide](packages/memoria-valkey/README.md) for cluster setup, ACL requirements, internal copies, and invalidation tracking.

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

Other common codes include `MEMORIA_INVALID_OPTIONS` for invalid input and `MEMORIA_CLOSED` for operations after shutdown. Backend failures preserve their underlying `cause`. See the [error reference](packages/memoria/README.md#errors) for the complete core list.

## Automatic cleanup

Caches and worker servers support `await using` on runtimes with explicit resource management:

```js
import { createValkeyCache } from '@platformatic/memoria-valkey'

await using cache = await createValkeyCache({ prefix: 'responses' })
await cache.set('user:1', { name: 'Ada' })
```

At scope exit, including when the body throws, `[Symbol.asyncDispose]()` calls and awaits `close()`. It waits for accepted work, releases owned resources, and propagates cleanup errors. Borrowed caches remain open unless `closeCache: true`. Use `await using`, not synchronous `using`; explicit `try`/`finally` with `await close()` remains supported.

## Things to know

- Replacing an entry replaces its tags and parent dependencies too. Include them again if they should remain.
- In-memory values are stored by reference. Mutating a returned object changes the cached value; use `set()` when you need dependent entries to be invalidated.
- IDs must be non-empty. IDs and tags must be well-formed Unicode without `{`, `}`, or `::`; single colons are allowed.
- Concurrent changes are not isolated, and multi-step operations are not rolled back on failure. See the [API reference](packages/memoria/README.md) for ordering and pagination guarantees.

## Documentation

- [Core API reference](packages/memoria/README.md): methods, options, errors, lifecycle, workers, and custom caches.
- [Valkey/Redis](packages/memoria-valkey/README.md): installation, connections, tracking, and backend limitations.
- [Design](docs/design.md): dependency semantics and implementation decisions.
- [Contributing](CONTRIBUTING.md): building, testing, and coverage.

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for setup instructions, tests, coverage requirements, and DCO sign-off.

## License

Copyright © Platformatic.

Licensed under the [Apache License, Version 2.0](LICENSE.md).
