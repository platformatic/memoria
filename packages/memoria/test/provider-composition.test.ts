import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import {
  Cache,
  WorkerProvider,
  createCache,
  createProvider,
  createWorkerCache,
  createWorkerServer,
  Protocol,
  type CacheOptions,
  type ProviderAPI,
  type ProviderOperation,
  type ProviderResult,
  type WorkerProviderOptions
} from '../src/index.ts'
import { attachPort } from './ports.ts'

test('local and worker options are validated by their respective implementations', async t => {
  const provider = createProvider()
  t.after(() => provider.close())
  for (const options of [{ ttl: -1 }, { provider, ttl: 100 }, { provider, staleTtl: 1 }] satisfies CacheOptions[]) {
    assert.throws(() => createCache(options), { code: 'MEMORIA_INVALID_OPTIONS' })
  }
  for (const options of [
    {},
    { threadId: -1 },
    { threadId: 1, connectTimeout: -1 },
    { threadId: 1, requestTimeout: 0.5 }
  ] satisfies WorkerProviderOptions[]) {
    assert.throws(() => new WorkerProvider(options), { code: 'MEMORIA_INVALID_OPTIONS' })
  }
  const { port1, port2 } = new MessageChannel()
  t.after(() => {
    port1.close()
    port2.close()
  })
  assert.throws(() => new WorkerProvider({ messagePort: port1, name: 'invalid' }), {
    code: 'MEMORIA_INVALID_OPTIONS'
  })
  assert.throws(() => new WorkerProvider({ threadId: 1, messagePort: port1 }), {
    code: 'MEMORIA_INVALID_OPTIONS'
  })
  await provider.close()
  assert.throws(() => createCache({ provider }), { code: 'MEMORIA_CLOSED' })
})

test('a structural provider composes with the same cache locally and through a server', async t => {
  const inner = createProvider<number>()
  const sources: string[] = []
  const provider: ProviderAPI<number> = {
    get status () {
      return inner.status
    },
    dispatch<O extends ProviderOperation<number>> (operation: O, source: string): Promise<ProviderResult<number, O>> {
      sources.push(source)
      return inner.dispatch(operation, source)
    },
    subscribe: inner.subscribe.bind(inner),
    onClose: inner.onClose.bind(inner),
    close: inner.close.bind(inner)
  }
  const local = createCache({ provider })
  const server = await createWorkerServer({ provider })
  const remote = await createWorkerCache<number>({ messagePort: attachPort() })
  t.after(async () => {
    await remote.close()
    await local.close()
    await server.close()
    await provider.close()
  })
  assert.ok(local instanceof Cache)
  assert.equal('connect' in local, false)
  await local.set('a', 1, { tags: ['tag'] })
  assert.equal((await remote.get('a'))?.value, 1)
  assert.deepEqual(await Array.fromAsync(remote.listByTagsIterator(['tag'], { batchSize: 1 })), ['a'])
  assert.ok(sources.includes(local.id))
  assert.ok(sources.includes(remote.id))
  await remote.close()
  assert.equal(provider.status, 'ready')
})

test('a late response cannot settle the next request', async t => {
  const { port1, port2 } = new MessageChannel()
  port2.postMessage({ type: Protocol.READY })
  const cache = await createWorkerCache({ messagePort: port1, requestTimeout: 50 })
  t.after(() => cache.close())
  t.after(() => port2.close())

  const first = once(port2, 'message')
  const timedOut = assert.rejects(cache.get('first'), { code: 'MEMORIA_TIMEOUT' })
  const [old] = await first
  await timedOut
  port2.once('message', request => {
    port2.postMessage({ type: Protocol.RESPONSE, id: old.id, result: undefined })
    port2.postMessage({
      type: Protocol.RESPONSE,
      id: request.id,
      result: {
        id: 'second',
        value: 42,
        parentIds: [],
        tags: [],
        createdAt: 0,
        updatedAt: 0,
        staleAt: null,
        expiresAt: null
      }
    })
  })
  assert.equal((await cache.get('second'))?.value, 42)
})
