import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test, type TestContext, describe } from 'node:test'
import { Worker, MessageChannel } from 'node:worker_threads'
import {
  MemoryCache,
  WorkerServer,
  createWorkerCache,
  createWorkerServer,
  type Cache,
  Deadlines,
  WorkerCache,
  Protocol,
  createCache,
  createMemoryCache,
  type Entry
} from '../src/index.ts'
import { attachPort } from './ports.ts'
import { isValidName } from '../src/validators.ts'
import { setImmediate } from 'node:timers/promises'

describe('cache', () => {
  test('large tag deletions and cascades yield while close waits for completion', async () => {
    for (const cascade of [false, true]) {
      const cache = createCache()
      await cache.set('root', 0, { tags: ['remove'] })
      for (let i = 0; i < 300; i++) {
        await cache.set(`entry-${i}`, i, cascade ? { parentIds: ['root'] } : { tags: ['remove'] })
      }
      let yielded = false
      const turn = setImmediate().then(() => { yielded = true })
      const deletion = cache.deleteByTags(['remove'])
      const closing = cache.close()
      await deletion
      assert.equal(yielded, true)
      await closing
      await turn
    }
  })

  test('worker discovery reports unsupported backends explicitly', async () => {
    await using host = createCache()
    Object.defineProperties(host, {
      listCaches: { value: undefined },
      pruneEmptyCaches: { value: undefined }
    })
    const view = host.namespace('users')
    assert.equal(view.listCaches, undefined)
    assert.equal(view.pruneEmptyCaches, undefined)
    await using server = await createWorkerServer({ cache: host, name: 'unsupported-discovery' })
    await using client = await createWorkerCache({ messagePort: attachPort('unsupported-discovery') })
    assert.equal(server.status, 'ready')
    await assert.rejects(client.listCaches(), { code: 'MEMORIA_UNSUPPORTED_OPERATION' })
    await assert.rejects(client.pruneEmptyCaches(), { code: 'MEMORIA_UNSUPPORTED_OPERATION' })
  })

  test('worker discovery delegates to the host without applying the value schema', async () => {
    const caches = [{ prefix: 'active', size: 2 }]
    await using host = Object.assign(createCache(), {
      listCaches: async () => caches,
      pruneEmptyCaches: async () => ['empty']
    })
    await using server = await createWorkerServer({ cache: host, name: 'supported-discovery' })
    await using client = await createWorkerCache({
      messagePort: attachPort('supported-discovery'),
      schema: {
        '~standard': {
          version: 1,
          vendor: 'test',
          validate: () => assert.fail('Discovery must not validate values.')
        }
      }
    })
    assert.equal(server.status, 'ready')
    assert.deepEqual(await client.listCaches(), caches)
    assert.deepEqual(await client.pruneEmptyCaches(), ['empty'])
    const view = client.namespace('users')
    assert.deepEqual(await view.listCaches(), caches)
    assert.deepEqual(await view.pruneEmptyCaches(), ['empty'])
  })

  test('deleteByTags validates the entire filter and deletes overlapping matches before close', async () => {
    await using cache = createCache()
    await cache.set('parent', 1, { tags: ['red', 'blue'] })
    await cache.set('child', 2, { tags: ['green'], parentIds: ['parent'] })
    await cache.set('other', 3, { tags: ['green'] })
    await cache.set('keep', 4, { tags: ['red'] })
    await cache.deleteByTags([])
    await assert.rejects(cache.deleteByTags(['red', '::private']), { code: 'MEMORIA_INVALID_OPTIONS' })
    assert.deepEqual(await cache.list(), ['parent', 'child', 'other', 'keep'])

    await cache.deleteByTags([['red', 'blue'], 'green'])
    assert.deepEqual(await cache.list(), ['keep'])
    const pending = cache.deleteByTags(['red'])
    await cache.close()
    await pending
    await assert.rejects(cache.deleteByTags(['red']), { code: 'MEMORIA_CLOSED' })
  })

  test('discovery distinguishes namesakes and counts only live entries before cleanup', async t => {
    t.mock.timers.enable({ apis: ['Date'], now: 100 })
    await using first = createCache({ name: 'users', expirationResolution: 10000 })
    await using second = createMemoryCache({ name: 'users' })
    await using hidden = new MemoryCache({ discoverable: false })
    await hidden.set('private', 1)
    await first.set('expired', 1, { ttl: 50 })
    await first.set('stale', 2, { ttl: 50, staleTtl: 100 })
    t.mock.timers.tick(100)

    assert.deepEqual(await first.listCaches(), [
      { id: first.id, name: 'users', size: 1 },
      { id: second.id, name: 'users', size: 0 }
    ])
    const closing = first.close()
    assert.deepEqual(await second.listCaches(), [{ id: second.id, name: 'users', size: 0 }])
    await closing
    await assert.rejects(first.listCaches(), { code: 'MEMORIA_CLOSED' })
    await assert.rejects(first.pruneEmptyCaches(), { code: 'MEMORIA_CLOSED' })
  })

  test('memory discovery and pruning work through a worker and writes restore registrations', async t => {
    t.mock.timers.enable({ apis: ['Date'], now: 100 })
    await using host = createCache({ discoverable: false })
    await using active = createCache({ name: 'active', expirationResolution: 10000 })
    await using expired = createCache({ name: 'expired', expirationResolution: 10000 })
    await using empty = createCache({ name: 'empty' })
    await active.set('stale', 1, { ttl: 50, staleTtl: 100 })
    await expired.set('expired', 1, { ttl: 50 })
    t.mock.timers.tick(100)
    await using server = await createWorkerServer({ cache: host, name: 'memory-discovery' })
    await using client = await createWorkerCache({ messagePort: attachPort('memory-discovery') })
    assert.equal(server.status, 'ready')
    assert.deepEqual(await client.listCaches(), [
      { id: active.id, name: 'active', size: 1 },
      { id: expired.id, name: 'expired', size: 0 },
      { id: empty.id, name: 'empty', size: 0 }
    ])
    assert.deepEqual(await client.pruneEmptyCaches(), [expired.id, empty.id])
    assert.equal(empty.status, 'ready')
    assert.deepEqual(await active.pruneEmptyCaches(), [])
    assert.deepEqual(await client.listCaches(), [{ id: active.id, name: 'active', size: 1 }])

    await empty.set('new', 2)
    assert.deepEqual(await host.listCaches(), [
      { id: active.id, name: 'active', size: 1 },
      { id: empty.id, name: 'empty', size: 1 }
    ])
    await active.delete('stale')
    assert.deepEqual(await active.pruneEmptyCaches(), [active.id])
    await active.set('new', 3)
    assert.deepEqual(await active.listCaches(), [
      { id: empty.id, name: 'empty', size: 1 },
      { id: active.id, name: 'active', size: 1 }
    ])
  })

  test('closing a pruned cache does not register it again', async () => {
    await using cache = createCache()
    await using observer = createCache({ discoverable: false })
    assert.deepEqual(await observer.pruneEmptyCaches(), [cache.id])
    await cache.close()
    assert.deepEqual(await observer.listCaches(), [])
  })

  test('await using closes memory caches on normal and exceptional scope exit', async () => {
    let disposed: Cache
    {
      await using cache = createCache()
      disposed = cache
      await cache.set('value', 1)
    }

    assert.equal(disposed.status, 'closed')
    assert.equal(disposed[Symbol.asyncDispose](), disposed.close())
    const cause = new Error('scope failed')
    await assert.rejects(async () => {
      await using cache = createCache()
      disposed = cache
      throw cause
    }, cause)
    assert.equal(disposed.status, 'closed')
  })

  test('asynchronous disposal drains accepted work and propagates cleanup errors', async t => {
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const cache = createCache({
      schema: {
        '~standard': {
          version: 1,
          vendor: 'test',
          validate: async () => {
            started.resolve()
            await release.promise
            return { value: 1 }
          }
        }
      }
    })
    const pending = cache.set('value', 1)
    await started.promise
    const disposal = cache[Symbol.asyncDispose]()
    assert.equal(disposal, cache.close())
    assert.equal(cache.status, 'closing')
    release.resolve()
    await pending
    await disposal
    assert.equal(cache.status, 'closed')

    const cause = new Error('cleanup failed')
    const failing = createCache()
    failing.onClose(() => {
      throw cause
    })
    await assert.rejects(failing[Symbol.asyncDispose](), cause)
    assert.equal(failing.status, 'closed')
    t.after(() => failing.close().catch(() => {}))
  })

  async function openCache (t: TestContext, mode: string): Promise<Cache<number>> {
    if (mode === 'local') {
      const cache = new MemoryCache<number>()
      t.after((): Promise<void> => cache.close())
      return cache
    }

    const worker = new Worker(new URL('./worker.ts', import.meta.url), { workerData: mode })
    const remote = once(worker, 'message').then(([port]): Promise<Cache<number>> =>
      createWorkerCache(mode === 'messagePort' ? { messagePort: port } : { threadId: worker.threadId, name: 'worker' }))
    t.after(async (): Promise<void> => {
      try {
        const cache = await remote.catch((): undefined => undefined)
        await cache?.close()
      } finally {
        await worker.terminate()
      }
    })

    return remote
  }

  test('a thread without a matching default server rejects the connection', async t => {
    const worker = new Worker(new URL('./worker.ts', import.meta.url))
    t.after(() => worker.terminate())
    await once(worker, 'message')
    await assert.rejects(createWorkerCache({ threadId: worker.threadId, connectTimeout: 100 }), {
      code: 'MEMORIA_CONNECT_FAILED'
    })
  })

  test('metadata reads respect stale and expired deadlines', async t => {
    t.mock.timers.enable({ apis: ['Date'], now: 100 })
    await using cache = createCache<number>()
    await cache.set('key', 1, { ttl: 100, staleTtl: 100, metadata: false })
    t.mock.timers.tick(100)
    assert.equal(await cache.getMetadata('key'), undefined)
    assert.equal(await cache.getMetadata('key', { allowStale: true }), false)
    t.mock.timers.tick(100)
    await cache.updateMetadata('key', true)
    assert.equal(await cache.getMetadata('key', { allowStale: true }), undefined)
  })

  for (const mode of ['local', 'messagePort', 'threadId']) {
    test(`${mode}: metadata updates preserve the value, deadlines and descendants`, async t => {
      const cache = await openCache(t, mode)
      await cache.updateMetadata('missing', 1)
      assert.equal(await cache.get('missing'), undefined)
      await cache.set('root', 1, { metadata: { revision: 1 }, ttl: 60000, tags: ['red'] })
      await cache.set('child', 2, { parentIds: ['root'] })
      const before = await cache.get('root')
      assert.deepEqual(before?.metadata, { revision: 1 })
      await cache.updateMetadata('root', { revision: 2 })
      assert.deepEqual(await cache.getMetadata('root'), { revision: 2 })
      const expected = { ...before, metadata: { revision: 2 } }
      assert.deepEqual(await cache.get('root'), expected)
      assert.deepEqual(await cache.listByTags(['red'], { withValues: true }), [expected])
      assert.deepEqual(await cache.children('root'), ['child'])
      await cache.updateMetadata('root', undefined)
      assert.equal(await cache.getMetadata('root'), undefined)
      await cache.updateMetadata('root', null)
      assert.equal(await cache.getMetadata('root'), null)
      await cache.set('root', 3)
      assert.equal(await cache.getMetadata('root'), undefined)
    })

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
      assert.deepEqual(await Array.fromAsync(cache.childrenIterator('a', { recursive: true, batchSize: 1 })), [
        'b',
        'c'
      ])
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

    test(`${mode}: rewriting a parent invalidates descendants and preserves creation time`, async t => {
      const cache = await openCache(t, mode)
      await cache.set('a', 1, { parentIds: ['b'], tags: ['shared'] })
      await cache.set('b', 2, { parentIds: ['a'] })
      const original = await cache.get('a')
      await cache.set('a', 4)
      await cache.set('unrelated', 0)
      assert.equal(await cache.get('b'), undefined)
      assert.equal((await cache.get('a'))!.createdAt, original!.createdAt)
      assert.deepEqual(await cache.listByTags(['shared']), [])
    })
  }

  function timedCache (t: TestContext): MemoryCache {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
    const cache = new MemoryCache({ maxEntries: 2, expirationResolution: 1000 })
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
    t.mock.timers.tick(15)
    await cache.set('third', 3)
    assert.equal(await cache.get('child'), undefined)
    assert.deepEqual(await cache.list({ expired: true }), ['parent', 'third'])
  })

  test('remote disconnect closes the cache but leaves the shared cache open', async t => {
    const store = new MemoryCache()
    const server = new WorkerServer({ cache: store })
    t.after(() => store.close())
    t.after(() => server.close())
    const cache = await createWorkerCache({ messagePort: attachPort() })
    t.after((): Promise<void> => cache.close())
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
    assert.equal(store.status, 'ready')
  })
})

describe('deadlines', () => {
  test('renewing then deleting a key leaves only live deadlines', () => {
    const deadlines = new Deadlines()
    deadlines.set('first', 1)
    deadlines.set('last', 1000)

    // These stale deadlines cannot be removed by peeking while the first key is live.
    for (let at = 2; at < 100; at++) {
      deadlines.set('renewed', at)
      assert.equal(deadlines.first?.id, 'first')
    }

    deadlines.set('renewed', null)
    deadlines.set('first', null)
    assert.deepEqual(deadlines.first, { id: 'last', at: 1000 })

    deadlines.set('last', null)
    assert.equal(deadlines.first, undefined)
  })
})

describe('edge-cases', () => {
  test('the validators entry point exposes name validation', (): void => {
    assert.equal(isValidName('valid:name'), true)
    assert.equal(isValidName('invalid::name'), false)
  })

  test('a local cache supports tag iteration and rejects late close listeners', async (): Promise<void> => {
    const cache = new MemoryCache()
    try {
      assert.equal('connect' in cache, false)
      await cache.set('a', 1, { tags: ['tag'] })
      assert.deepEqual(await Array.fromAsync(cache.listByTagsIterator(['tag'])), ['a'])
    } finally {
      await cache.close()
    }
    assert.throws((): unknown => cache.onClose((): void => {}), { code: 'MEMORIA_CLOSED' })
  })

  test('a connection failure releases the worker port', async (t): Promise<void> => {
    const cause = new Error('connection failed')
    t.mock.method(WorkerCache.prototype, 'connect', async (): Promise<never> => {
      throw cause
    })
    const { port1, port2 } = new MessageChannel()
    t.after(() => port2.close())
    const closed = once(port2, 'close')
    port2.postMessage({ type: Protocol.READY })
    await assert.rejects(createWorkerCache({ messagePort: port1 }), cause)
    await closed
  })

  test('a cache rejects close listeners and ignores a late timer after close', async (t): Promise<void> => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1 })
    const schedule = t.mock.method(globalThis, 'setTimeout')
    const store = new MemoryCache()
    const listener = (): void => {}
    await store.set('entry', 1, { ttl: 10 })
    const callback = schedule.mock.calls[0].arguments[0]
    await store.close()
    assert.throws(() => store.onClose(listener), { code: 'MEMORIA_CLOSED' })
    await callback()
    assert.equal(store.status, 'closed')
    assert.equal(schedule.mock.callCount(), 1)
  })
})

describe('regressions', () => {
  test('duplicate removal of close listeners is harmless for caches and worker caches', async t => {
    const { port1, port2 } = new MessageChannel()
    port2.postMessage({ type: Protocol.READY })
    const store = await createWorkerCache({ messagePort: port1 })
    const cache = store
    t.after(() => port2.close())
    t.after(() => store.close())
    t.after(() => cache.close())
    const unsubscribe = cache.onClose(() => {})
    const direct = store.onClose(() => {})
    unsubscribe()
    unsubscribe()
    direct()
    direct()
    await store.close()
    await assert.rejects(store.get('a'), { code: 'MEMORIA_CLOSED' })
    assert.throws(() => store.onClose(() => {}), { code: 'MEMORIA_CLOSED' })
  })

  test('overlapping writes replace obsolete parent and tag indexes', async t => {
    const cache = createCache()
    t.after(() => cache.close())
    await Promise.all([
      cache.set('key', 1, { tags: ['old'], parentIds: ['before'] }),
      cache.set('key', 2, { tags: ['new'], parentIds: ['after'] })
    ])
    assert.equal((await cache.get('key'))?.value, 2)
    assert.deepEqual(await cache.listByTags(['old']), [])
    assert.deepEqual(await cache.children('before'), [])
    assert.deepEqual(await cache.children('after'), ['key'])
  })

  test('a cache wraps a failure while releasing its in-memory collections', async t => {
    const store = createMemoryCache()
    const cause = new Error('collection cleanup failed')
    const clear = Map.prototype.clear
    t.mock.method(
      Map.prototype,
      'clear',
      function (this: Map<unknown, unknown>): never {
        clear.call(this)
        throw cause
      },
      { times: 1 }
    )
    await assert.rejects(store.close(), { code: 'MEMORIA_CLOSE_FAILED', cause })
    assert.equal(store.status, 'closed')
  })

  test('background expiration propagates dependency failures and still finishes its request', async t => {
    for (const closeDuringFailure of [false, true]) {
      const store = new MemoryCache({ ttl: 1 })
      const schedule = t.mock.method(globalThis, 'setTimeout')
      await store.set('entry', 1)
      const callback = schedule.mock.calls[0].arguments[0] as () => Promise<void>
      schedule.mock.restore()
      const cause = new Error('clock failed')
      const clock = t.mock.method(Date, 'now', (): never => {
        if (closeDuringFailure) {
          store.close().catch(assert.fail)
        }
        throw cause
      })
      await assert.rejects(callback(), cause)
      clock.mock.restore()
      await store.close()
    }
  })

  test('worker cleanup preserves a failing port close and still notifies listeners', async t => {
    const { port1, port2 } = new MessageChannel()
    t.after(() => port2.close())
    port2.postMessage({ type: Protocol.READY })
    const store = await createWorkerCache({ messagePort: port1 })
    const close = port1.close.bind(port1)
    const cause = new Error('port cleanup failed')
    t.mock.method(port1, 'close', (): never => {
      close()
      throw cause
    })
    const observed = t.mock.fn()
    store.onClose(observed)
    await assert.rejects(store.close(), { code: 'MEMORIA_CLOSE_FAILED', cause })
    assert.equal(observed.mock.calls[0].arguments[0].cause, cause)
  })

  test('closing a worker cache during its readiness event cannot expose a ready connection', async t => {
    const { port1, port2 } = new MessageChannel()
    t.after(() => port2.close())
    const store = new WorkerCache({ messagePort: port1 })
    port1.once('message', () => {
      store.close().catch(assert.fail)
    })
    const connecting = assert.rejects(store.connect(), { code: 'MEMORIA_CONNECT_FAILED' })
    port2.postMessage({ type: Protocol.READY })
    await connecting
    await store.close()
  })

  test('removing worker close listeners prevents callbacks', async t => {
    const { port1, port2 } = new MessageChannel()
    t.after(() => port2.close())
    port2.postMessage({ type: Protocol.READY })
    const store = await createWorkerCache({ messagePort: port1 })
    const removed = t.mock.fn()
    store.onClose(removed)()
    await store.close()
    assert.equal(removed.mock.callCount(), 0)
  })

  test('a server ignores requests arriving while an accepted operation is draining', async t => {
    const inner = createMemoryCache()
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    let calls = 0
    const get = inner.get.bind(inner)
    t.mock.method(inner, 'get', async (key: string) => {
      calls++
      started.resolve()
      await release.promise
      return get(key)
    })
    const server = new WorkerServer({ cache: inner })
    const { port1, port2 } = new MessageChannel()
    process.emit('workerMessage', { type: Protocol.CONNECT, name: 'default', port: port2 }, 0)
    const cache = await createWorkerCache({ messagePort: port1 })
    t.after(() => inner.close())
    t.after(() => cache.close())
    const pending = cache.get('first')
    await started.promise
    const closing = server.close()
    port1.postMessage({ type: Protocol.GET, key: 'late', id: 2, source: cache.id })
    await setImmediate()
    release.resolve()
    await pending
    await closing
    assert.equal(calls, 1)
  })

  test('a server reports a failure closing an invalid request port', async t => {
    const server = new WorkerServer()
    t.after(() => server.close())
    const { port1, port2 } = new MessageChannel()
    const warn = t.mock.method(process, 'emitWarning', (): void => {})
    const close = port2.close.bind(port2)
    const cause = new Error('invalid peer cleanup failed')
    process.emit('workerMessage', { type: Protocol.CONNECT, name: 'default', port: port2 }, 0)
    await once(port1, 'message')
    t.mock.method(port2, 'close', (): never => {
      close()
      throw cause
    })
    port1.postMessage(null)
    await once(port1, 'close')
    await setImmediate()
    assert.equal(warn.mock.calls[0].arguments[0], cause)
  })

  for (const error of [undefined, new Error('peer failed')]) {
    test(`remote errors without a separate code remain usable (${error?.message ?? 'no payload'})`, async t => {
      const { port1, port2 } = new MessageChannel()
      t.after(() => port2.close())
      port2.postMessage({ type: Protocol.READY })
      const cache = await createWorkerCache({ messagePort: port1 })
      t.after(() => cache.close())
      port2.once('message', request => port2.postMessage({ type: Protocol.ERROR, id: request.id, error }))
      await assert.rejects(cache.get('key'), error ?? { code: 'MEMORIA_UNKNOWN_MESSAGE' })
    })
  }
})

describe('cache-contract', () => {
  interface LocalCache {
    store: MemoryCache
    cache: MemoryCache
  }

  function local (t: TestContext): LocalCache {
    const store = new MemoryCache()
    const cache = store
    t.after(() => cache.close())
    t.after(() => store.close())
    return { store, cache }
  }

  test('a local cache is ready at construction', async (t): Promise<void> => {
    const { cache } = local(t)
    assert.equal(cache.status, 'ready')
    assert.equal(await cache.get('a'), undefined)
  })

  test('createMemoryCache returns a ready cache with the requested options', async (t): Promise<void> => {
    const store = createMemoryCache<number>({ maxEntries: 1 })
    const cache = store
    t.after(async (): Promise<void> => {
      await cache.close()
      await store.close()
    })

    assert.ok(store instanceof MemoryCache)
    assert.equal(store.status, 'ready')
    await cache.set('first', 1)
    assert.equal((await cache.get('first'))?.value, 1)
    await assert.rejects(cache.set('second', 2), { code: 'MEMORIA_FULL' })
  })

  test('a remote cache rejects requests before connecting', async (t): Promise<void> => {
    const { port1, port2 } = new MessageChannel()
    const store = new WorkerCache({ messagePort: port1 })
    t.after((): void => {
      port1.close()
      port2.close()
    })
    t.after((): Promise<void> => store.close())
    await assert.rejects(store.get('a'), { code: 'MEMORIA_NOT_CONNECTED' })
  })

  test('repeated local closure shares one promise and emits one notification', async (t): Promise<void> => {
    const closed = t.mock.fn()
    const cache = new MemoryCache()
    cache.onClose(closed)
    const closing = cache.close()
    assert.equal(cache.close(), closing)
    await closing
    assert.equal(cache.status, 'closed')
    assert.equal(closed.mock.callCount(), 1)
  })

  test('a synchronous close listener failure rejects closure and stops subsequent notifications', async t => {
    const store = new MemoryCache()
    const cause = new Error('close listener failed')
    const closed = t.mock.fn()
    store.onClose((): never => {
      throw cause
    })
    store.onClose(closed)
    await assert.rejects(store.close(), cause)
    assert.equal(store.status, 'closed')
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

  test('validity and deletion operations update the stored entry', async t => {
    const { cache, store } = local(t)
    await cache.set('a', 1)
    const expiresAt = Date.now() + 60000
    await store.updateValidity('a', expiresAt)
    assert.equal((await cache.get('a'))?.expiresAt, expiresAt)
    await store.delete('a')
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
})

describe('cache-interface', () => {
  test('a cache implements typed operations and single-page listings', async t => {
    const store: Cache<number> = createMemoryCache<number>()
    t.after(() => store.close())

    assert.equal(store.status, 'ready')
    await store.set('parent', 1)
    await store.set('child', 2, { parentIds: ['parent'], tags: ['tag'] })
    const entry: Entry<number> | undefined = await store.get('child')
    assert.equal(entry?.value, 2)

    const entries: Entry<number>[] = await store.list({ offset: 1, limit: 1, withValues: true })
    assert.deepEqual(
      entries.map(item => item.id),
      ['child']
    )
    const ids: string[] = await store.listByTags(['tag'], { offset: 0, limit: 1 })
    assert.deepEqual(ids, ['child'])
    assert.deepEqual(await store.children('parent', { offset: 0, limit: 1 }), ['child'])

    const expiresAt = Date.now() + 60_000
    await store.updateValidity('parent', expiresAt)
    assert.equal((await store.get('child'))?.expiresAt, expiresAt)
    await store.delete('parent')
    assert.equal(await store.get('child'), undefined)
  })

  test('cache pages validate bounds and allow empty pages', async t => {
    const store: Cache = createMemoryCache()
    t.after(() => store.close())

    for (const options of [
      { offset: -1, limit: 1 },
      { offset: 0, limit: -1 },
      { offset: 0.5, limit: 1 }
    ]) {
      await assert.rejects(store.list(options), {
        code: 'MEMORIA_INVALID_OPTIONS'
      })
      await assert.rejects(store.listByTags(['tag'], options), {
        code: 'MEMORIA_INVALID_OPTIONS'
      })
      await assert.rejects(store.children('parent', options), {
        code: 'MEMORIA_INVALID_OPTIONS'
      })
    }
    assert.deepEqual(await store.list({ offset: 0, limit: 0 }), [])
  })

  test('non-listing operations ignore unrelated pagination options', async t => {
    const store: Cache<number> = createMemoryCache<number>()
    t.after(() => store.close())
    const setOptions = { ttl: 60_000, offset: -1, limit: -1 }
    const getOptions = { allowStale: true, offset: -1, limit: -1 }

    await store.set('key', 1, setOptions)
    const entry = await store.get('key', getOptions)
    assert.equal(entry?.value, 1)
  })

  test('cache close drains accepted operations and notifies listeners once', async () => {
    const store: Cache<number> = createMemoryCache<number>()
    const closed: (Error | undefined)[] = []
    const unsubscribe = store.onClose((): never => {
      assert.fail('An unsubscribed listener must not run.')
    })
    unsubscribe()
    store.onClose((error): void => {
      assert.equal(store.status, 'closed')
      closed.push(error)
    })

    const pending = store.set('key', 1)
    const closing = store.close()
    assert.equal(store.status, 'closing')
    assert.equal(store.close(), closing)
    await assert.rejects(store.get('key'), { code: 'MEMORIA_CLOSED' })
    assert.throws(() => store.onClose(() => {}), { code: 'MEMORIA_CLOSED' })
    await pending
    await closing
    assert.equal(store.status, 'closed')
    assert.deepEqual(closed, [undefined])
  })
})

describe('options', () => {
  for (const key of ['ttl', 'staleTtl', 'maxEntries', 'expirationResolution']) {
    test(`rejects invalid ${key}`, () => {
      for (const value of [-1, 0.5, Infinity, NaN]) {
        assert.throws(() => createMemoryCache({ [key]: value }), { code: 'MEMORIA_INVALID_OPTIONS' })
      }
    })
  }
})
