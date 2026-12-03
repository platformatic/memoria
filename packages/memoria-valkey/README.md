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

`createValkeyCache<T>(options)` waits for command and subscription connections and returns a ready `Cache<T>`. If setup fails, it releases the connections and local cache before rejecting. There is no separate initialization call in the application setup.

Setup requires `COMMAND INFO HSETEX` to succeed on every primary and confirm support for `HSETEX`. ACLs must permit this capability check even when `HSETEX` itself is allowed. All probe errors, including `NOPERM`, reject setup with `MEMORIA_STORAGE_ERROR` and retain the original cause; the tracking mode does not bypass this check.

`ValkeyCache` implements `Cache` without extending the in-memory cache. It composes an in-memory cache for recently accessed entries. Valkey remains authoritative for dependency traversal, listings, and expiration bounds.

The local cache stores complete remote entries as values, without rebuilding their parent or tag indexes locally. Local fills and invalidations are ordered so an invalidation can prevent an in-flight read from repopulating a stale copy.

## Worker server

Create the server in the thread that will host the shared cache:

```ts
import { createValkeyServer } from '@platformatic/memoria-valkey'

const server = await createValkeyServer({
  name: 'responses',
  prefix: 'responses',
  connection: { host: 'localhost', port: 6379 }
})

// During shutdown:
await server.close()
```

The factory returns a ready `Server`. `name` is required. With cache settings, the factory creates a connected Valkey cache and transfers its ownership to the server. Closing the server also closes that cache. If server setup fails, the factory closes the cache before rejecting.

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

To share an existing ready cache, pass `{ cache, name }` instead of backend settings. It is borrowed, so the caller retains ownership:

```ts
const cache = await createValkeyCache({ prefix: 'responses' })
const server = await createValkeyServer({ cache, name: 'responses' })

await server.close()
await cache.close()
```

## Cache options

| Option                 | Type and default               | Meaning                                                                                                                    |
| ---------------------- | ------------------------------ | -------------------------------------------------------------------------------------------------------------------------- |
| `prefix`               | Required `string`              | Namespace shared by caches using the same entries. Must be non-empty, well-formed Unicode without `{`, `}`, or `::`.       |
| `connection`           | `RedisOptions` from `iovalkey` | Standalone connection settings, or base settings for cluster nodes. Supports the driver's authentication and TLS settings. |
| `nodes`                | Non-empty `ClusterNode[]`      | Seed nodes selecting cluster mode.                                                                                         |
| `cluster`              | `ClusterOptions`               | Cluster driver settings; requires `nodes`.                                                                                 |
| `tracking`             | `'auto'`                       | `'auto'`, `'native'`, or `'pubsub'`; see below.                                                                            |
| `serializer`           | V8 codec                       | A `Serializer<T>` with synchronous `serialize(value): Buffer` and `deserialize(bytes): T`. Metadata-only reads bypass it.  |
| `ttl`                  | `0`                            | Default fresh lifetime in milliseconds.                                                                                    |
| `staleTtl`             | `0`                            | Default additional stale lifetime in milliseconds.                                                                         |
| `maxEntries`           | Unlimited                      | Limits local copies, not the shared Valkey database. A full local cache does not reject the backend write.                 |
| `expirationResolution` | `1` ms                         | Local cleanup timing only. Shared expiration is handled by Valkey.                                                         |

Use `prefix`, not the driver's `keyPrefix`. For a cluster, pass `nodes` and optional `cluster` settings rather than only a standalone endpoint. Each cache owns its connections.

The package exports `ValkeyCacheOptions`, `ValkeyServerOptions`, `NewValkeyServerOptions`, `SharedValkeyServerOptions`, `Serializer`, and `Tracking`. Custom application behavior should compose `Cache<T>`; there are no subclass extension hooks.

The cache exposes the full [core API](../../docs/reference.md#cache-api), including lists with `offset` and `limit`, and asynchronous iterators with `batchSize`. No wrapper is needed.

## Tracking and invalidation

Internal publish/subscribe is always active and invalidates local copies after changes by peer caches. Native tracking supplies additional invalidations:

- `'auto'` attempts native tracking and falls back to classic publication only for recognized ACL denials or unsupported `CLIENT`, `CLIENT ID`, or `CLIENT TRACKING` replies. Other setup errors and failures to disable tracking propagate.
- `'native'` requires tracking setup to succeed.
- `'pubsub'` skips native tracking.

In standalone mode the cache uses one command and one subscription connection. In cluster mode the driver manages command connections, and the cache opens a subscriber on every primary. Native tracking must be consistent across the primaries.

Tracking uses `CLIENT TRACKING ON BCAST` for entry keys, with RESP2 redirection to the subscriber and the `__redis__:invalidate` channel. It observes external writes, deletion, expiration, and eviction after the signal arrives.

A tracking signal removes local copies without deleting descendants. Classic messages from another cache also remove local copies, without repeating traversal or republishing. A cache ignores its own classic publications. There is no public change-event API.

Subscription loss and recovery discard local copies because events may have been missed. Pub/sub-only mode does not observe writes by other programs or eviction; a local copy can remain until its own expiration. Native tracking does not make reads transactional.

Valkey expiration and local cleanup discard expired entries without an application notification API.

## Consistency and serialization

Values must be supported by the configured serializer even for calls in the same thread. The default uses Node.js V8 serialization. Values accessed through workers must additionally support structured clone.

Entry and index writes are not atomic. A command failure can leave some changes applied. Concurrent caches are not isolated, and listing is not a snapshot. Iterator pages repeat index reads and ordering.

Expired entry keys and index fields are removed by Valkey. The `expired` listing option cannot recover already removed data. Listing removes orphan index references when it finds them.

The v2 key layout neither reads, migrates, nor deletes v1 keys. Use a separate deployment namespace when migrating an application from an incompatible layout.

See [DESIGN.md](DESIGN.md) for key formats, hash fields, cluster routing, operation sequencing, and local invalidation.

## Errors

Use `error.code` and inspect `cause` for the underlying failure:

| Code                           | Meaning                                                                                         |
| ------------------------------ | ----------------------------------------------------------------------------------------------- |
| `MEMORIA_STORAGE_ERROR`        | A command, capability check, or connection setup failed.                                        |
| `MEMORIA_MISSING_DEPENDENCY`   | The cache driver could not be loaded.                                                           |
| `MEMORIA_SERIALIZATION_FAILED` | A value could not be serialized or deserialized.                                                |
| `MEMORIA_NOT_CONNECTED`        | A lower-level cache instance was used before connection setup completed. Use the async factory. |
| `MEMORIA_INVALID_OPTIONS`      | Invalid backend, lifetime, naming, or pagination settings.                                      |
| `MEMORIA_CLOSED`               | An operation was requested during or after closure.                                             |
| `MEMORIA_CLOSE_FAILED`         | Cleanup failed; inspect the retained cause.                                                     |

Worker transport errors are documented in the [core API reference](../../docs/reference.md#errors).

If server startup and cache cleanup both fail, `createValkeyServer` throws `MemoriaError` with code `MEMORIA_INITIALIZATION_FAILED`. Its cause is an `AggregateError` containing the startup error followed by the cleanup error.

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
