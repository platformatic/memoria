import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { Worker } from 'node:worker_threads'
import { Cache, Provider, Server, type CacheEvent } from '../src/index.ts'
import { Protocol } from '../src/shared.ts'
import { attachPort } from './ports.ts'

async function openCache (t: TestContext, mode: string): Promise<Cache<number>> {
  if (mode === 'local') {
    const cache = new Cache<number>()
    t.after((): Promise<void> => cache.close())
    return cache
  }

  const worker = new Worker(new URL('./worker.ts', import.meta.url), { workerData: mode })
  const remote = once(worker, 'message').then(
    ([port]): Cache<number> =>
      new Cache(mode === 'messagePort' ? { messagePort: port } : { threadId: worker.threadId, name: 'worker' })
  )
  t.after(async (): Promise<void> => {
    try {
      const cache = await remote.catch((): undefined => undefined)
      await cache?.close()
    } finally {
      await worker.terminate()
    }
  })

  const cache = await remote
  await cache.connect()
  return cache
}

test('a thread without a matching default server rejects the connection', async t => {
  const worker = new Worker(new URL('./worker.ts', import.meta.url))
  t.after(() => worker.terminate())
  await once(worker, 'message')
  const cache = new Cache({ threadId: worker.threadId, connectTimeout: 100 })
  t.after((): Promise<void> => cache.close())
  await assert.rejects(cache.connect(), { code: 'MEMORIA_CONNECT_FAILED' })
})

for (const mode of ['local', 'messagePort', 'threadId']) {
  test(`${mode}: invalid names reject before invalidating descendants`, async t => {
    const cache = await openCache(t, mode)
    await cache.set('root', 1)
    await cache.set('child', 2, { parentIds: ['root'] })
    const error = { code: 'MEMORIA_INVALID_OPTIONS' }
    for (const id of ['', '{a', 'a}', 'a::b', '\ud800']) {
      await assert.rejects(cache.get(id), error)
      await assert.rejects(cache.set('root', 3, { parentIds: [id] }), error)
    }
    await assert.rejects(cache.set('root', 3, { tags: ['x::y'] }), error)
    await assert.rejects(cache.listByTags([['ok', 'bad}']]), error)
    await assert.rejects(cache.children('bad{'), error)
    await assert.rejects(cache.delete(''), error)
    await assert.rejects(cache.updateValidity('a::b', null), error)
    assert.equal((await cache.get('child'))?.value, 2)
  })

  test(`${mode}: a newly written parent bounds children even in a cycle`, async t => {
    const cache = await openCache(t, mode)
    await cache.set('a', 1, { parentIds: ['b'], tags: ['first', 'shared'] })
    await cache.set('b', 2, { ttl: 60_000, parentIds: ['a'], tags: ['shared'] })
    assert.equal((await cache.get('a'))!.expiresAt, (await cache.get('b'))!.expiresAt)
  })

  test(`${mode}: recursive iteration visits a shared child once`, async t => {
    const cache = await openCache(t, mode)
    await cache.set('b', 2, { parentIds: ['a'] })
    await cache.set('c', 3, { parentIds: ['a', 'b', 'virtual'] })
    assert.deepEqual(await Array.fromAsync(cache.childrenIterator('a', { recursive: true, batchSize: 1 })), ['b', 'c'])
  })

  test(`${mode}: tag groups intersect and an empty group matches nothing`, async t => {
    const cache = await openCache(t, mode)
    await cache.set('a', 1, { tags: ['first', 'shared'] })
    await cache.set('b', 2, { tags: ['shared'] })
    assert.deepEqual(await cache.listByTags([['first', 'shared'], []]), ['a'])
  })

  test(`${mode}: list iteration starts at the requested offset`, async t => {
    const cache = await openCache(t, mode)
    await cache.set('a', 1)
    await cache.set('b', 2)
    assert.deepEqual(await Array.fromAsync(cache.listIterator({ offset: 1, batchSize: 1 })), ['b'])
  })

  test(`${mode}: deleting a virtual parent deletes its children`, async t => {
    const cache = await openCache(t, mode)
    await cache.set('c', 3, { parentIds: ['virtual'] })
    await cache.delete('virtual')
    assert.equal(await cache.get('c'), undefined)
  })

  test(`${mode}: rewriting a parent delivers descendant deletes before update`, async t => {
    const cache = await openCache(t, mode)
    await cache.set('a', 1, { parentIds: ['b'], tags: ['shared'] })
    await cache.set('b', 2, { parentIds: ['a'] })
    const original = await cache.get('a')
    const events: CacheEvent[] = []
    const unsubscribe = cache.subscribe((event): void => {
      events.push(event)
    })
    await cache.set('a', 4)
    unsubscribe()
    await cache.set('unrelated', 0)
    assert.deepEqual(
      events.map(e => [e.type, e.id, e.source]),
      [
        ['delete', 'b', cache.id],
        ['update', 'a', cache.id]
      ]
    )
    assert.equal((await cache.get('a'))!.createdAt, original!.createdAt)
    assert.deepEqual(await cache.listByTags(['shared']), [])
  })
}

test('subscriptions follow their own port through unsubscribe and disconnect', async t => {
  const provider = new Provider()
  const server = new Server({ provider })
  await server.start()
  t.after(() => server.close())
  t.after(() => provider.close())

  const port = attachPort()
  const other = new Cache({ messagePort: attachPort() })
  t.after(() => port.close())
  t.after(() => other.close())
  await Promise.all([once(port, 'message'), other.connect()])
  const seen: string[] = []
  other.subscribe((event): void => {
    seen.push(event.id)
  })
  await other.get('barrier')

  // Each response follows all events for that request on the same port.
  const types: string[] = []
  port.on('message', (msg): void => {
    types.push(msg.type)
  })
  port.postMessage({ type: Protocol.SUBSCRIBE })
  port.postMessage({ type: Protocol.SET, id: 1, key: 'a', source: 'writer', value: 1 })
  await once(port, 'message')
  await once(port, 'message')
  port.postMessage({ type: Protocol.UNSUBSCRIBE })
  port.postMessage({ type: Protocol.SET, id: 2, key: 'b', source: 'writer', value: 2 })
  await once(port, 'message')
  assert.deepEqual(types, [Protocol.EVENT, Protocol.RESPONSE, Protocol.RESPONSE])

  port.postMessage({ type: Protocol.SUBSCRIBE })
  port.postMessage({ type: Protocol.GET, id: 3, key: 'a', source: 'writer' })
  await once(port, 'message')
  port.close()
  await other.set('c', 3)
  assert.deepEqual(seen, ['a', 'b', 'c'])
})

function timedCache (t: TestContext): Cache {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const cache = new Cache({ maxEntries: 2, expirationResolution: 1000 })
  t.after(() => cache.close())
  return cache
}

test('stale entries are returned only when requested', async t => {
  const cache = timedCache(t)
  await cache.set('parent', 1, { ttl: 10, staleTtl: 20 })
  t.mock.timers.tick(10)
  assert.equal(await cache.get('parent'), undefined)
  assert.equal((await cache.get('parent', { allowStale: true }))!.value, 1)
})

test('raising a parent deadline leaves the child at its tighter bound', async t => {
  const cache = timedCache(t)
  await cache.set('parent', 1)
  await cache.set('child', 2, { parentIds: ['parent'] })
  await cache.updateValidity('parent', 1015)
  await cache.updateValidity('parent', null)
  assert.equal((await cache.get('child'))!.expiresAt, 1015)
  t.mock.timers.tick(15)
  assert.equal(await cache.get('child', { allowStale: true }), undefined)
  assert.deepEqual(await cache.list({ expired: true }), ['parent', 'child'])
})

test('capacity checks reclaim expired entries before rejecting new writes', async t => {
  const cache = timedCache(t)
  await cache.set('parent', 1)
  await cache.set('child', 2, { ttl: 15 })
  await assert.rejects(cache.set('third', 3), { code: 'MEMORIA_FULL' })
  const events: CacheEvent[] = []
  cache.subscribe((event): void => {
    events.push(event)
  })
  t.mock.timers.tick(15)
  await cache.set('third', 3)
  assert.deepEqual(
    events.filter(e => e.type === 'expire').map(e => e.id),
    ['child']
  )
})

test('remote disconnect closes the cache but leaves the shared provider open', async t => {
  const provider = new Provider()
  const server = new Server({ provider })
  t.after(() => provider.close())
  t.after(() => server.close())
  await server.start()
  const cache = new Cache({ messagePort: attachPort() })
  t.after((): Promise<void> => cache.close())
  await cache.connect()
  const disconnected = Promise.withResolvers<Error | undefined>()
  cache.onClose(disconnected.resolve)
  await assert.rejects(
    cache.set('fn', () => 1),
    { code: 'MEMORIA_SERIALIZATION_FAILED' }
  )
  const closed = server.close()
  assert.equal(server.close(), closed)
  await closed
  // The connection is intentionally unreferenced while idle.
  const keepAlive = setTimeout(() => disconnected.reject(new Error('missing disconnect')), 2000)
  try {
    assert.equal((await disconnected.promise)?.message, 'The connection was lost.')
  } finally {
    clearTimeout(keepAlive)
  }
  await assert.rejects(cache.get('x'), { code: 'MEMORIA_CLOSED' })
  assert.equal(provider.status, 'ready')
})
