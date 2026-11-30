# @platformatic/memoria

A dependency-aware cache for Node.js and worker threads. The core package does not depend on Valkey.

```sh
pnpm add @platformatic/memoria
```

```ts
import { Cache } from '@platformatic/memoria'

const cache = new Cache()
try {
  await cache.set('user:1', { name: 'Ada' })
  console.log(await cache.get('user:1'))
} finally {
  await cache.close()
}
```

Use `createProvider(options)` when you want to construct and share an in-memory provider explicitly. See the [Memoria repository](https://github.com/platformatic/memoria) for the API and setup examples.
