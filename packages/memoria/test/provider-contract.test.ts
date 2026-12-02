import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { Cache, MemoryProvider, WorkerProvider, createProvider } from '../src/index.ts'
import { MessageChannel } from 'node:worker_threads'
import { Protocol } from '../src/shared.ts'

interface LocalCache {
  provider: MemoryProvider
  cache: Cache
}

function local (t: TestContext): LocalCache {
  const provider = new MemoryProvider()
  const cache = new Cache({ provider })
  t.after(() => cache.close())
  t.after(() => provider.close())
  return { provider, cache }
}

test('a local cache is ready at construction', async (t): Promise<void> => {
  const { cache } = local(t)
  assert.equal(cache.status, 'ready')
  assert.equal(await cache.get('a'), undefined)
})

test('createProvider returns a ready provider with the requested options', async (t): Promise<void> => {
  const provider = createProvider<number>({ maxEntries: 1 })
  const cache = new Cache({ provider })
  t.after(async (): Promise<void> => {
    await cache.close()
    await provider.close()
  })

  assert.ok(provider instanceof MemoryProvider)
  assert.equal(provider.status, 'ready')
  await cache.set('first', 1)
  assert.equal((await cache.get('first'))?.value, 1)
  await assert.rejects(cache.set('second', 2), { code: 'MEMORIA_FULL' })
})

test('a remote cache rejects requests before connecting', async (t): Promise<void> => {
  const { port1, port2 } = new MessageChannel()
  const provider = new WorkerProvider({ messagePort: port1 })
  t.after((): void => {
    port1.close()
    port2.close()
  })
  t.after((): Promise<void> => provider.close())
  await assert.rejects(provider.dispatch({ type: Protocol.GET, key: 'a' }, 'client'), { code: 'MEMORIA_NOT_CONNECTED' })
})

test('closing a local cache releases its owned provider exactly once', async (t): Promise<void> => {
  const close = t.mock.method(MemoryProvider.prototype, 'close')
  const cache = new Cache()
  const closing = cache.close()
  assert.equal(cache.close(), closing)
  await closing
  assert.equal(close.mock.callCount(), 1)
})

test('a synchronous close listener failure rejects closure and stops subsequent notifications', async t => {
  const provider = new MemoryProvider()
  const cause = new Error('close listener failed')
  const closed = t.mock.fn()
  provider.onClose((): never => {
    throw cause
  })
  provider.onClose(closed)
  await assert.rejects(provider.close(), cause)
  assert.equal(provider.status, 'closed')
  assert.equal(closed.mock.callCount(), 0)
})

test('invalid TTL rejects a rewrite without changing its previous value', async t => {
  const { cache } = local(t)
  await cache.set('key', 1)
  await assert.rejects(cache.set('key', 2, { ttl: -1 }), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.equal((await cache.get('key'))?.value, 1)
})

test('validity updates reject fractional timestamps and ignore missing entries', async t => {
  const { cache } = local(t)
  await assert.rejects(cache.updateValidity('a', 0.5), { code: 'MEMORIA_INVALID_OPTIONS' })
  await cache.updateValidity('a', null)
  assert.deepEqual(await cache.list(), [])
})

test('changing a parent deadline cannot lengthen a shorter-lived child', async t => {
  const { cache } = local(t)
  await cache.set('p', 0)
  await cache.set('c', 1, { ttl: 30000, parentIds: ['p'] })
  const previous = await cache.get('c')
  await cache.updateValidity('p', Date.now() + 60000)
  await cache.updateValidity('c', previous!.expiresAt)
  assert.equal((await cache.get('c'))?.expiresAt, previous!.expiresAt)
})

test('dispatched validity and deletion operations update the stored entry', async t => {
  const { cache, provider } = local(t)
  await cache.set('a', 1)
  const expiresAt = Date.now() + 60000
  await provider.dispatch({ type: Protocol.UPDATE_VALIDITY, key: 'a', expiresAt }, 'source')
  assert.equal((await cache.get('a'))?.expiresAt, expiresAt)
  await provider.dispatch({ type: Protocol.DELETE, key: 'a' }, 'source')
  assert.equal(await cache.get('a'), undefined)
})

test('rewriting an entry removes superseded tag and parent references', async t => {
  const { cache } = local(t)
  await cache.set('key', 1, { tags: ['old'], parentIds: ['before'] })
  await cache.set('key', 1, { tags: ['new'], parentIds: ['after'] })
  assert.deepEqual(await cache.children('before'), [])
  assert.deepEqual(await cache.listByTags(['old']), [])
  assert.equal((await cache.children('after', { withValues: true }))[0].value, 1)
})

test('extending a persistent entry to infinity preserves its validity', async t => {
  const { cache } = local(t)
  await cache.set('a', 1)
  await cache.updateValidity('a', null)
  assert.equal((await cache.get('a'))?.expiresAt, null)
})

for (const options of [{ offset: -1 }, { batchSize: 0 }]) {
  test(`iterator rejects ${JSON.stringify(options)} before fetching a page`, async t => {
    const { cache } = local(t)
    await assert.rejects(cache.listIterator(options).next(), { code: 'MEMORIA_INVALID_OPTIONS' })
  })
}
