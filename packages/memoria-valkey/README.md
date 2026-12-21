# @platformatic/memoria-valkey

A Memoria cache for Valkey 9+ or Redis 8+, in standalone or cluster mode. The package depends on `iovalkey` and loads it when establishing the connection.

```sh
pnpm add @platformatic/memoria @platformatic/memoria-valkey
```

```ts
import { createValkeyCache } from '@platformatic/memoria-valkey'

const cache = await createValkeyCache({ prefix: 'responses' })
try {
  await cache.set('user:1', { name: 'Ada' })
} finally {
  await cache.close()
}
```

`createValkeyCache<T>(options)` waits for command and subscription connections and returns a ready `ValkeyCache<T>`. If setup fails, it releases the connections and any owned internal cache before rejecting. There is no separate initialization call in the application setup.

The cache supports `await using` for asynchronous cleanup:

```js
await using cache = await createValkeyCache({ prefix: 'responses' })
await cache.set('user:1', { name: 'Ada' })
```

`[Symbol.asyncDispose]()` delegates to `close()` with the same ownership and error behavior. A supplied internal cache is closed only with `closeCache: true`.

Setup requires `COMMAND INFO HSETEX` to succeed on every primary and confirm support for `HSETEX`. ACLs must permit this capability check even when `HSETEX` itself is allowed. All probe errors, including `NOPERM`, reject setup with `MEMORIA_STORAGE_ERROR` and retain the original cause; the tracking mode does not bypass this check.

`ValkeyCache` implements `Cache` without extending the in-memory cache. By default it creates and owns an in-memory cache for recently accessed entries. Valkey remains authoritative for dependency traversal, listings, and expiration bounds.

The internal cache stores complete remote entries as values, without rebuilding their parent or tag indexes internally. Internal cache operations run without a queue. Reads bypass these copies while fills or invalidations are in progress, and sequence tokens prevent obsolete fills from leaving stale copies behind.

## Compose an internal cache

Pass any `Cache<Entry<T>>` implementation as `cache`. For example:

```ts
import { createMemoryCache, type Entry } from '@platformatic/memoria'
import { createValkeyCache } from '@platformatic/memoria-valkey'

const internal = createMemoryCache<Entry<{ name: string }>>({ maxEntries: 1_000 })
const cache = await createValkeyCache({
  prefix: 'responses',
  cache: internal,
  closeCache: true
})

await cache.set('user:1', { name: 'Ada' })
await cache.close()
```

Ownership follows `createWorkerServer`: an implicit cache is always owned; a supplied cache is borrowed by default. Set `closeCache: true` to close it on shutdown or failed setup. Without that option, the caller closes the supplied cache.

Internal cache IDs are namespaced per Valkey cache instance. Full invalidations delete only that instance's copies; they do not close or replace the supplied cache or delete unrelated entries. The internal cache must honor per-entry TTL and `staleTtl` options. Configure its capacity and cleanup timing directly; `maxEntries` and `expirationResolution` on the Valkey options affect only the implicit memory cache.

## Worker server

Create the server in the thread that will host the shared cache:

```ts
import { createWorkerServer } from '@platformatic/memoria'
import { createValkeyCache } from '@platformatic/memoria-valkey'

const cache = await createValkeyCache({
  prefix: 'responses',
  connection: { host: 'localhost', port: 6379 }
})
const server = await createWorkerServer({
  name: 'responses',
  cache,
  closeCache: true
})

// During shutdown:
await server.close()
```

The worker factory returns a ready `Server`. `closeCache: true` transfers ownership of the supplied Valkey cache to the server. Closing the server also closes that cache. If server setup fails, the factory closes the cache before rejecting.

A client in another thread uses the ordinary worker cache factory:

```ts
import { createWorkerCache } from '@platformatic/memoria'

const cache = await createWorkerCache({ threadId: hostThreadId, name: 'responses' })
try {
  await cache.set('worker:status', 'ready')
} finally {
  await cache.close()
}
```

To retain ownership of the Valkey cache, omit `closeCache`:

```ts
const cache = await createValkeyCache({ prefix: 'responses' })
const server = await createWorkerServer({ cache, name: 'responses' })

await server.close()
await cache.close()
```

## Cache options

The optional `schema` implements Standard Schema v1 for entry values. It validates writes, decoded values, internal hits, and value-bearing listings and iterators. See the [schema guide](../../README.md#validate-cached-values) for application examples using Zod and a TypeBox adapter, type inference, and generating schemas from TypeScript types.

| Option                 | Type and default               | Meaning                                                                                                                              |
| ---------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------ |
| `prefix`               | Required `string`              | Namespace shared by caches using the same entries. Must be non-empty, well-formed Unicode without `{`, `}`, or `::`.                 |
| `schema`               | None                           | Standard Schema v1 for entry values. Validates writes and every returned value.                                                      |
| `cache`                | Implicit memory cache          | Any `Cache<Entry<T>>` for internal copies. Supplied caches are borrowed by default.                                                  |
| `closeCache`           | `false` for supplied caches    | Close a supplied internal cache on shutdown or failed setup. Implicit caches are always closed.                                      |
| `connection`           | `RedisOptions` from `iovalkey` | Standalone connection settings, or base settings for cluster nodes. Supports the driver's authentication and TLS settings.           |
| `reconnectAttempts`    | `Infinity`                     | Maximum attempts per disconnect. Set to `0` to close immediately. |
| `reconnectInterval`    | `1000` ms                      | Delay before each attempt, or `(attempt: number) => number` starting at attempt `1`. |
| `nodes`                | Non-empty `ClusterNode[]`      | Seed nodes selecting cluster mode.                                                                                                   |
| `cluster`              | `ClusterOptions`               | Cluster driver settings; requires `nodes`.                                                                                           |
| `tracking`             | `'auto'`                       | `'auto'`, `'native'`, or `'pubsub'`; see below.                                                                                      |
| `serializer`           | MessagePack (`msgpack5`)       | Synchronous `(value: T) => Buffer` function. Supply it together with `deserializer`.                                                 |
| `deserializer`         | MessagePack (`msgpack5`)       | Synchronous `(bytes: Buffer) => T` function. Metadata-only reads bypass it.                                                          |
| `ttl`                  | `0`                            | Default fresh lifetime in milliseconds.                                                                                              |
| `staleTtl`             | `0`                            | Default additional stale lifetime in milliseconds.                                                                                   |
| `maxEntries`           | Unlimited                      | Limits copies in the implicit memory cache, not the shared Valkey database. A full internal cache does not reject the backend write. |
| `expirationResolution` | `1` ms                         | Implicit memory cache cleanup timing only. Shared expiration is handled by Valkey.                                                   |

Use `prefix`, not the driver's `keyPrefix`. For a cluster, pass `nodes` and optional `cluster` settings rather than only a standalone endpoint. Each cache owns its connections.

The package exports `ValkeyCacheOptions`, `Serializer`, `Deserializer`, and `Tracking`. Custom application behavior should compose `Cache<T>`; there are no subclass extension hooks.

For example, to use a custom text codec:

```ts
const cache = await createValkeyCache<string>({
  prefix: 'text',
  serializer: value => Buffer.from(value),
  deserializer: bytes => bytes.toString()
})
```

The cache exposes the full [core API](../memoria/README.md#cache-api), including lists with `offset` and `limit`, and asynchronous iterators with `batchSize`. No wrapper is needed.

[Namespace views](../memoria/README.md#namespaces) share the same Valkey prefix. Clients map IDs locally and use the existing tag indexes for namespace listings. Entries written before namespace indexing remain readable by ID and appear in namespace listings after their next `set()`.

## Cache discovery

```ts
import { createValkeyCache } from '@platformatic/memoria-valkey'

await using cache = await createValkeyCache({
  prefix: 'responses',
  connection: { host: '127.0.0.1', port: 6379 }
})
const caches = await cache.listCaches() // [{ prefix: 'responses', size: 42 }]
const removed = await cache.pruneEmptyCaches() // ['old-responses']
```

Both methods reuse the cache's internal connection and discover all registered prefixes on the same server or cluster. They are also available on a worker client when its server hosts a Valkey cache. Backends without discovery support reject these worker requests with `MEMORIA_UNSUPPORTED_OPERATION`. Each `set()` registers the prefix with `SADD memoria:v2:caches` after writing the entry and its indexes. Grant writers access to this shared key. Registration failures reject `set()` even though the entry has already been stored. Older prefixes appear on their next write.

Listing uses `SMEMBERS` and concurrent `HLEN` reads. It counts each prefix once, excludes empty indexes and leaves the registry intact. Sizes reflect index fields and may include orphan references. Closing a client does not remove its prefix.

After deletion or expiration, run `cache.pruneEmptyCaches()` to remove empty prefixes with `SREM`. It rechecks each removed index and restores registrations for concurrent writes. Discovery is not a snapshot.

## Application metadata

[Application metadata](../memoria/README.md#application-metadata) uses a separate MessagePack hash field. `getMetadata()` reads only this field and its deadlines. `set()` reserves the field even when metadata is absent. `updateMetadata()` uses `HSETEX FXX` to avoid recreating expired keys and invalidates local and peer copies. Older entries without the field remain readable; metadata updates take effect after the next `set()`.

## Reconnection

After initial setup, losing the command connection or a cluster primary puts the cache in `reconnecting` and fires `onDisconnect(error)` once. New requests reject immediately with `MEMORIA_DISCONNECTED`. Pending requests reject with the same code once the driver, local cache or schema validator settles. Memoria overrides the driver's command connection retry, offline queue and resend settings. It never replays interrupted requests. A write may already have taken effect.

The cache clears its internal copies, reconnects and restores subscriptions and tracking before returning to `ready` and firing `onReconnect()`. Both registration methods return unsubscribe functions. Success resets the attempt count. For exponential backoff, use `reconnectInterval: attempt => Math.min(1000 * 2 ** (attempt - 1), 30000)`.

`close()` cancels recovery. Exhausting attempts closes the cache and passes the last error to `onClose`. Delays must be integer milliseconds from `0` to `2147483647`; a throwing or invalid backoff ends recovery with `MEMORIA_INVALID_OPTIONS`. Subscribers still reconnect independently when only a subscription is lost.

## Tracking and invalidation

Internal publish/subscribe is always active and invalidates internal copies after changes by peer caches. Native tracking supplies additional invalidations:

- `'auto'` attempts native tracking and falls back to classic publication only for recognized ACL denials or unsupported `CLIENT`, `CLIENT ID`, or `CLIENT TRACKING` replies. Other setup errors and failures to disable tracking propagate.
- `'native'` requires tracking setup to succeed.
- `'pubsub'` skips native tracking.

In standalone mode the cache uses one command and one subscription connection. In cluster mode the driver manages command connections, and the cache opens a subscriber on every primary. Native tracking must be consistent across the primaries.

Tracking uses `CLIENT TRACKING ON BCAST` for entry keys, with RESP2 redirection to the subscriber and the `__redis__:invalidate` channel. It observes external writes, deletion, expiration, and eviction after the signal arrives.

A tracking signal removes internal copies without deleting descendants. Classic messages from another cache also remove internal copies, without repeating traversal or republishing. A cache ignores its own classic publications. There is no public change-event API.

Subscription loss and recovery discard internal copies because events may have been missed. Pub/sub-only mode does not observe writes by other programs or eviction; an internal copy can remain until its own expiration. Native tracking does not make reads transactional.

Valkey expiration and internal cache cleanup discard expired entries without an application notification API.

## Consistency and serialization

Use ordinary JavaScript objects, arrays, and primitive values in both memory and Valkey. Custom prototypes and methods are not preserved; getters can become ordinary properties containing their evaluated values, and functions are not supported. Values must be supported by the configured serializer even for calls in the same thread.

The default uses MessagePack through `msgpack5` 7.0.1 or later, with `msgpack5({ mapExtension: 0x4d })`, matching Watt. The package is imported during `connect()` only when custom codec functions have not been supplied. It preserves plain objects, `Map`, `Date`, and `Buffer` values. Object properties with `undefined` values are omitted; `Set`, `RegExp`, and `Error` instances are not preserved. `bigint` values and top-level `undefined` are not supported. Values accessed through workers must additionally support structured clone. Metadata always uses this MessagePack codec, even when custom value codecs are supplied, and loads it lazily when needed.

An optional `schema` validates values before `set()` changes storage or invalidates dependencies, after decoding remote values, and on internal cache hits. Listings and iterators validate every returned value when `withValues: true`. Metadata-only and ID-only reads bypass value validation. Schema failures use `MEMORIA_VALIDATION_FAILED`, independently of serializer failures.

The new codec cannot read entries written by the previous `msgpackr` or V8 serializers. Use a fresh `prefix` when upgrading, including when custom value codecs are supplied, because metadata also changes format. Custom value codecs can retain the previous value format, but do not change the metadata codec. There is no automatic codec migration; old and new deployments must not share a prefix.

Entry and index writes are not atomic. A command failure can leave some changes applied. Concurrent caches are not isolated, and listing is not a snapshot. Iterator pages repeat index reads and ordering.

Expired entry keys and index fields are removed by Valkey. The `expired` listing option cannot recover already removed data. Listing removes orphan index references when it finds them.

The v2 key layout neither reads, migrates, nor deletes v1 keys. Use a separate deployment namespace when migrating an application from an incompatible layout.

See [DESIGN.md](DESIGN.md) for key formats, hash fields, cluster routing, operation sequencing, and internal cache invalidation.

## Errors

Use `error.code` and inspect `cause` for the underlying failure:

| Code                           | Meaning                                                                                           |
| ------------------------------ | ------------------------------------------------------------------------------------------------- |
| `MEMORIA_STORAGE_ERROR`        | A command, capability check, or connection setup failed.                                          |
| `MEMORIA_MISSING_DEPENDENCY`   | The cache driver could not be loaded.                                                             |
| `MEMORIA_SERIALIZATION_FAILED` | A value could not be serialized or deserialized.                                                  |
| `MEMORIA_VALIDATION_FAILED`    | A value did not match the configured schema, or the validator threw. Inspect `cause` for details. |
| `MEMORIA_NOT_CONNECTED`        | A lower-level cache instance was used before connection setup completed. Use the async factory.   |
| `MEMORIA_DISCONNECTED`         | The command connection was lost or the cache is reconnecting. |
| `MEMORIA_INVALID_OPTIONS`      | Invalid backend, lifetime, naming, or pagination settings.                                        |
| `MEMORIA_CLOSED`               | An operation was requested during or after closure.                                               |
| `MEMORIA_CLOSE_FAILED`         | Cleanup failed; inspect the retained cause.                                                       |

Worker transport errors are documented in the [core API reference](../memoria/README.md#errors).

## Development

Run these commands from the repository root. Docker Compose provides Valkey 9 on `127.0.0.1:6379` and three cluster primaries on ports `7001`–`7003`:

```sh
docker compose up -d --wait
pnpm build
pnpm test
```

Use `pnpm test:coverage` for coverage, and `docker compose down` to stop the services. This package writes its HTML report to `packages/memoria-valkey/coverage/index.html` and enforces 100% statements, branches, functions, and lines per source file.

Tests are named after their source module. `test/index.test.ts` exercises mocked driver boundaries; `test/integration/index.test.ts` covers the same API with real standalone and cluster connections in a separate test process. `test/types.test.ts` verifies the type-only entry point.

`MEMORIA_TEST_SERVER` and `MEMORIA_TEST_CLUSTER` override the default endpoint URLs, `redis://127.0.0.1:6379` and `redis://127.0.0.1:7001`. Use dedicated test instances: integration tests write and delete cache data.
