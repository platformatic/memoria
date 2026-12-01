# @platformatic/memoria-providers-valkey

A Memoria provider for Valkey 9+ or Redis 8+, in standalone or cluster mode. The package depends on `iovalkey` and loads it when establishing the connection.

```sh
pnpm add @platformatic/memoria @platformatic/memoria-providers-valkey
```

```ts
import { createCache } from '@platformatic/memoria'
import { createValkeyProvider } from '@platformatic/memoria-providers-valkey'

const provider = await createValkeyProvider({ prefix: 'responses' })
const cache = createCache({ provider, ownsProvider: true })
try {
  await cache.set('user:1', { name: 'Ada' })
} finally {
  await cache.close()
}
```

`createValkeyProvider<T>(options)` waits for command and subscription connections and returns a ready `ProviderAPI<T>`. If setup fails, it releases the connections and local provider before rejecting. There is no separate initialization call in the application setup.

Setup requires `COMMAND INFO HSETEX` to succeed on every primary and confirm support for `HSETEX`. ACLs must permit this capability check even when `HSETEX` itself is allowed. All probe errors, including `NOPERM`, reject setup with `MEMORIA_STORAGE_ERROR` and retain the original cause; the tracking mode does not bypass this check.

`ValkeyProvider` implements `ProviderAPI` without extending the in-memory provider. It composes an in-memory provider for recently accessed entries. Valkey remains authoritative for dependency traversal, listings, and expiration bounds.

The local provider stores complete remote entries as values, without rebuilding their parent or tag indexes locally. Local fills and invalidations are ordered so an invalidation can prevent an in-flight read from repopulating a stale copy.

## Worker server

Create the server in the thread that will host the shared provider:

```ts
import { createValkeyServer } from '@platformatic/memoria-providers-valkey'

const server = await createValkeyServer({
  name: 'responses',
  prefix: 'responses',
  connection: { host: 'localhost', port: 6379 }
})

// During shutdown:
await server.close()
```

The factory returns a ready `ServerAPI`. `name` is required. With provider settings, the factory creates a connected Valkey provider and transfers its ownership to the server. Closing the server also closes that provider. If server setup fails, the factory closes the provider before rejecting.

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

To share an existing ready provider, pass `{ provider, name }` instead of backend settings. It is borrowed, so the caller retains ownership:

```ts
const provider = await createValkeyProvider({ prefix: 'responses' })
const server = await createValkeyServer({ provider, name: 'responses' })

await server.close()
await provider.close()
```

## Provider options

| Option                 | Type and default               | Meaning                                                                                                                    |
| ---------------------- | ------------------------------ | -------------------------------------------------------------------------------------------------------------------------- |
| `prefix`               | Required `string`              | Namespace shared by providers using the same entries. Must be non-empty, well-formed Unicode without `{`, `}`, or `::`.    |
| `connection`           | `RedisOptions` from `iovalkey` | Standalone connection settings, or base settings for cluster nodes. Supports the driver's authentication and TLS settings. |
| `nodes`                | Non-empty `ClusterNode[]`      | Seed nodes selecting cluster mode.                                                                                         |
| `cluster`              | `ClusterOptions`               | Cluster driver settings; requires `nodes`.                                                                                 |
| `tracking`             | `'auto'`                       | `'auto'`, `'native'`, or `'pubsub'`; see below.                                                                            |
| `serializer`           | V8 codec                       | A `Serializer<T>` with synchronous `serialize(value): Buffer` and `deserialize(bytes): T`. Metadata-only reads bypass it.  |
| `ttl`                  | `0`                            | Default fresh lifetime in milliseconds.                                                                                    |
| `staleTtl`             | `0`                            | Default additional stale lifetime in milliseconds.                                                                         |
| `maxEntries`           | Unlimited                      | Limits local copies, not the shared Valkey database. A full local provider does not reject the backend write.              |
| `expirationResolution` | `1` ms                         | Local cleanup timing only. Shared expiration is handled by Valkey.                                                         |

Use `prefix`, not the driver's `keyPrefix`. For a cluster, pass `nodes` and optional `cluster` settings rather than only a standalone endpoint. Each provider owns its connections.

The package exports `ValkeyProviderOptions`, `ValkeyServerOptions`, `Serializer`, and `Tracking` types. Custom application behavior should compose `CacheAPI` or `ProviderAPI`; there are no subclass extension hooks.

## Tracking and events

Classic publish/subscribe is always active and propagates Memoria change events. Native tracking supplies additional invalidations of local copies:

- `'auto'` attempts native tracking and falls back to classic publication only for recognized ACL denials or unsupported `CLIENT`, `CLIENT ID`, or `CLIENT TRACKING` replies. Other setup errors and failures to disable tracking propagate.
- `'native'` requires tracking setup to succeed.
- `'pubsub'` skips native tracking.

In standalone mode the provider uses one command and one subscription connection. In cluster mode the driver manages command connections, and the provider opens a subscriber on every primary. Native tracking must be consistent across the primaries.

Tracking uses `CLIENT TRACKING ON BCAST` for entry keys, with RESP2 redirection to the subscriber and the `__redis__:invalidate` channel. It observes external writes, deletion, expiration, and eviction after the signal arrives.

A tracking signal removes local copies without generating a cache event or deleting descendants. Classic messages from another provider remove local copies and forward the original event, without republishing it. A provider ignores its own classic publications.

Subscription loss and recovery discard local copies because events may have been missed. Pub/sub-only mode does not observe writes by other programs or eviction; a local copy can remain until its own expiration. Native tracking does not make reads transactional.

Valkey expiration does not produce a Memoria `expire` event. Local cleanup of read-through copies also does not produce application events.

## Consistency and serialization

Values must be supported by the configured serializer, including when a cache calls the provider in the same thread. The default uses Node.js V8 serialization. Remote cache values must additionally support structured clone.

Entry and index writes are not atomic. A command failure can leave some changes applied. Concurrent providers are not isolated, and listing is not a snapshot. Iterator pages repeat index reads and ordering.

Expired entry keys and index fields are removed by Valkey. The `expired` listing option cannot recover already removed data. Listing removes orphan index references when it finds them.

The v2 key layout neither reads, migrates, nor deletes v1 keys. Use a separate deployment namespace when migrating an application from an incompatible layout.

See [DESIGN.md](DESIGN.md) for key formats, hash fields, cluster routing, operation sequencing, and local invalidation.

## Errors

Use `error.code` and inspect `cause` for the underlying failure:

| Code                           | Meaning                                                                                            |
| ------------------------------ | -------------------------------------------------------------------------------------------------- |
| `MEMORIA_STORAGE_ERROR`        | A command, capability check, or connection setup failed.                                           |
| `MEMORIA_MISSING_DEPENDENCY`   | The provider driver could not be loaded.                                                           |
| `MEMORIA_SERIALIZATION_FAILED` | A value could not be serialized or deserialized.                                                   |
| `MEMORIA_NOT_CONNECTED`        | A lower-level provider instance was used before connection setup completed. Use the async factory. |
| `MEMORIA_INVALID_OPTIONS`      | Invalid backend, lifetime, naming, or pagination settings.                                         |
| `MEMORIA_CLOSED`               | An operation was requested during or after closure.                                                |
| `MEMORIA_CLOSE_FAILED`         | Cleanup failed; inspect the retained cause.                                                        |

Worker transport errors are documented in the [core API reference](../../docs/reference.md#errors).

## Development

Run these commands from the repository root. Docker Compose provides Valkey 9 on `127.0.0.1:6379` and three cluster primaries on ports `7001`–`7003`:

```sh
docker compose up -d --wait
pnpm build
pnpm test
```

Use `pnpm test:coverage` for coverage, and `docker compose down` to stop the services. This package writes its HTML report to `packages/memoria-providers-valkey/coverage/index.html` and enforces 100% statements, branches, functions, and lines per source file.

`MEMORIA_TEST_SERVER` and `MEMORIA_TEST_CLUSTER` override the default endpoint URLs, `redis://127.0.0.1:6379` and `redis://127.0.0.1:7001`. The standalone suite creates a temporary ACL user and disconnects its own named subscribers.
