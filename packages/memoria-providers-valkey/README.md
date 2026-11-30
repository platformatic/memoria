# @platformatic/memoria-providers-valkey

A Memoria provider for Valkey 9+ or Redis 8+. It loads its driver when the provider connects.

```sh
pnpm add @platformatic/memoria @platformatic/memoria-providers-valkey
```

```ts
import { Cache } from '@platformatic/memoria'
import { createValkeyProvider } from '@platformatic/memoria-providers-valkey'

const provider = await createValkeyProvider({ prefix: 'responses' })
try {
  const cache = new Cache({ provider })
  try {
    await cache.set('user:1', { name: 'Ada' })
  } finally {
    await cache.close()
  }
} finally {
  await provider.close()
}
```

See the [Memoria repository](https://github.com/platformatic/memoria) for connection, cluster, and tracking options.
