import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test, type TestContext, describe } from 'node:test'
import { Worker, MessageChannel } from 'node:worker_threads'
import {
  MemoryCache,
  WorkerServer,
  createWorkerCache,
  createWorkerServer,
  Protocol,
  WorkerCache,
  createMemoryCache,
  type Entry
} from '../src/index.ts'
import type * as ServerModule from '../src/worker.ts'
import { setImmediate } from 'node:timers/promises'
import { attachPort } from './ports.ts'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { registerHooks } from 'node:module'

describe('server', () => {
  for (const closeCache of [false, true]) {
    test(`await using disposes a server and client and respects ownership (owned: ${closeCache})`, async () => {
      await using store = new MemoryCache()
      let disposedServer: WorkerServer
      let disposedClient: WorkerCache
      const before = process.listenerCount('workerMessage')
      {
        await using server = new WorkerServer({ cache: store, closeCache, name: 'disposal' })
        disposedServer = server
        {
          const port = attachPort('disposal')
          await using client = new WorkerCache({ messagePort: port })
          await client.connect()
          disposedClient = client
          await client.set('value', 1)
        }

        assert.equal(disposedClient.status, 'closed')
        assert.equal(store.status, 'ready')
        assert.equal(disposedClient[Symbol.asyncDispose](), disposedClient.close())
      }

      assert.equal(disposedServer.status, 'closed')
      assert.equal(store.status, closeCache ? 'closed' : 'ready')
      assert.equal(process.listenerCount('workerMessage'), before)
      assert.equal(disposedServer[Symbol.asyncDispose](), disposedServer.close())
    })
  }

  test('a server factory returns a ready server and closes its default cache once', async t => {
    const closeCache = t.mock.method(MemoryCache.prototype, 'close')
    const server = await createWorkerServer()
    assert.equal(server.status, 'ready')
    assert.match(server.id, /^[\da-f-]{36}$/)
    const closing = server.close()
    assert.equal(server.close(), closing)
    await closing
    assert.equal(server.status, 'closed')
    assert.equal(closeCache.mock.callCount(), 1)
  })

  test('server construction rejects closed caches', async () => {
    const store = new MemoryCache()
    await store.close()
    assert.throws(() => new WorkerServer({ cache: store }), { code: 'MEMORIA_CLOSED' })
  })

  for (const closeCache of [false, true]) {
    test(`server startup cleans up a failed listener registration (owned: ${closeCache})`, async t => {
      const cause = new Error('listener registration failed')
      const store = new MemoryCache()
      t.after(() => store.close())
      const previous = process.listenerCount('workerMessage')
      t.mock.method(
        process,
        'on',
        (): never => {
          throw cause
        },
        { times: 1 }
      )
      await assert.rejects(createWorkerServer({ cache: store, closeCache }), {
        code: 'MEMORIA_INITIALIZATION_FAILED',
        cause
      })
      assert.equal(process.listenerCount('workerMessage'), previous)
      if (closeCache) await store.close()
      assert.equal(store.status, closeCache ? 'closed' : 'ready')
    })
  }

  test('server close wraps an owned cache failure', async t => {
    const cause = new Error('cache cleanup failed')
    t.mock.method(MemoryCache.prototype, 'close', async (): Promise<never> => {
      throw cause
    })
    const server = new WorkerServer()
    await assert.rejects(server.close(), { code: 'MEMORIA_CLOSE_FAILED', cause })
    assert.equal(server.status, 'closed')
  })

  test('a server leaves a borrowed cache open', async () => {
    const store = new MemoryCache()
    const server = await createWorkerServer({ cache: store })
    await server.close()
    assert.equal(store.status, 'ready')
    await store.close()
  })

  test(
    'real worker clients share entries, invalidation and graceful server shutdown',
    {
      timeout: 5000
    },
    async t => {
      const worker = new Worker(new URL('./worker.ts', import.meta.url))
      t.after(() => worker.terminate())
      await once(worker, 'message')
      const options = { threadId: worker.threadId, name: 'worker' }
      const writer = await createWorkerCache<number>(options)
      const reader = await createWorkerCache<number>(options)
      t.after(() => writer.close())
      t.after(() => reader.close())

      await writer.set('parent', 1)
      await writer.set('child', 2, { parentIds: ['parent'], tags: ['tag'] })
      assert.equal((await reader.get('child'))?.value, 2)
      assert.deepEqual(await reader.listByTags(['tag']), ['child'])
      await writer.delete('parent')
      assert.equal(await reader.get('child'), undefined)

      const disconnected = Promise.withResolvers<Error | undefined>()
      reader.onClose(disconnected.resolve)
      worker.postMessage('close')
      await once(worker, 'message')
      const error = await disconnected.promise
      assert.ok(error && 'code' in error)
      assert.equal(error.code, 'MEMORIA_DISCONNECTED')
      assert.equal(reader.status, 'closed')
    }
  )

  test('terminating a real hosting worker rejects an outstanding request', { timeout: 5000 }, async t => {
    const worker = new Worker(new URL('./worker.ts', import.meta.url), { workerData: 'hang' })
    t.after(() => worker.terminate())
    await once(worker, 'message')
    const cache = await createWorkerCache({ threadId: worker.threadId, name: 'worker' })
    t.after(() => cache.close())
    const waiting = once(worker, 'message')
    const pending = assert.rejects(cache.get('wait'), { code: 'MEMORIA_DISCONNECTED' })
    await waiting
    await worker.terminate()
    await pending
    await cache.close()
    assert.equal(cache.status, 'closed')
  })
})

describe('lifecycle', () => {
  class GateCache extends MemoryCache {
    started: PromiseWithResolvers<void>
    release: PromiseWithResolvers<void>

    constructor () {
      super()
      this.started = Promise.withResolvers()
      this.release = Promise.withResolvers()
    }

    override async get (key: string): Promise<Entry | undefined> {
      if (key === 'wait') {
        this.started.resolve()
        await this.release.promise
      }
      return super.get(key)
    }
  }

  test('close drains pending requests and rejects new ones', async t => {
    const store = new GateCache()
    const server = new WorkerServer({ cache: store })
    const cache = store
    t.after(() => store.close())
    t.after(() => server.close())
    t.after((): Promise<void> => cache.close())
    const remote = await createWorkerCache({ messagePort: attachPort() })
    t.after(() => remote.close())
    const pending = remote.get('wait')
    await store.started.promise
    const draining = remote.close()
    try {
      await assert.rejects(remote.get('key'), { code: 'MEMORIA_CLOSED' })
      assert.equal(remote.status, 'closing')
    } finally {
      store.release.resolve()
    }
    assert.equal(await pending, undefined)
    await draining
    assert.equal(store.status, 'ready')
    await cache.close()
  })

  test('connect and request timeouts have distinct codes', async t => {
    const { port1, port2 } = new MessageChannel()
    t.after(() => port2.close())
    await assert.rejects(createWorkerCache({ messagePort: port1, connectTimeout: 20 }), {
      code: 'MEMORIA_CONNECT_FAILED'
    })
    const next = new MessageChannel()
    t.after(() => next.port2.close())
    next.port2.postMessage({ type: Protocol.READY })
    const cache = await createWorkerCache({ messagePort: next.port1, requestTimeout: 20 })
    t.after(() => cache.close())
    await assert.rejects(cache.get('key'), { code: 'MEMORIA_TIMEOUT' })
  })

  test('losing the server rejects an in-flight request and prevents reuse', async t => {
    const { port1, port2 } = new MessageChannel()
    port2.postMessage({ type: Protocol.READY })
    const cache = await createWorkerCache({ messagePort: port1 })
    t.after(() => cache.close())
    port2.once('message', msg => {
      assert.equal(msg.type, Protocol.GET)
      assert.equal(msg.source, cache.id)
      port2.close()
    })
    const disconnected = Promise.withResolvers<Error | undefined>()
    cache.onClose(disconnected.resolve)
    await assert.rejects(cache.get('missing'), { code: 'MEMORIA_DISCONNECTED' })
    const error = await disconnected.promise
    assert.ok(error && 'code' in error)
    assert.equal(error.code, 'MEMORIA_DISCONNECTED')
    assert.equal(cache.status, 'closed')
    await assert.rejects(cache.get('again'), { code: 'MEMORIA_CLOSED' })
  })

  test('a remote cache transitions to ready and notifies voluntary close once', async t => {
    const { port1, port2 } = new MessageChannel()
    port2.postMessage({ type: Protocol.READY })
    const cache = await createWorkerCache({ messagePort: port1 })
    t.after(() => cache.close())
    t.after(() => port2.close())

    const onClose = t.mock.fn()
    cache.onClose((error): void => onClose(cache.status, error))

    assert.equal(cache.status, 'ready')
    assert.equal(onClose.mock.callCount(), 0)

    const closing = cache.close()
    assert.equal(cache.close(), closing)
    await closing
    assert.equal(cache.status, 'closed')
    assert.deepEqual(
      onClose.mock.calls.map((call): unknown[] => call.arguments),
      [['closed', undefined]]
    )
  })

  test('renewal reschedules cleanup and expires each entry independently', async t => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
    const cache = new MemoryCache()
    t.after(() => cache.close())
    await cache.set('late', 1, { ttl: 200 })
    await cache.set('early', 2, { ttl: 50 })
    await cache.set('middle', 3, { ttl: 100 })
    await cache.set('child', 4, { parentIds: ['early'] })
    await cache.updateValidity('early', 1300)
    await cache.delete('middle')
    const remaining = [['late', 'early'], ['early'], []]
    for (const [index, delta] of [50, 150, 100].entries()) {
      t.mock.timers.tick(delta)
      await setImmediate()
      assert.deepEqual(await cache.list({ expired: true }), remaining[index])
    }
    assert.deepEqual(await cache.list({ expired: true }), [])
  })
})

describe('close-events', () => {
  test('cache implementations expose lifecycle listeners but no change subscription API', async () => {
    const store = new MemoryCache()
    const cache = store
    const { port1, port2 } = new MessageChannel()
    const worker = new WorkerCache({ messagePort: port1 })
    try {
      for (const target of [cache, store, worker]) {
        assert.equal('subscribe' in target, false)
        assert.equal(typeof target.onClose, 'function')
      }
      for (const type of ['SUBSCRIBE', 'UNSUBSCRIBE', 'EVENT']) {
        assert.equal(type in Protocol, false)
      }
    } finally {
      await cache.close()
      await store.close()
      await worker.close()
      port2.close()
    }
  })

  test('worker mutations produce correlated responses without change notifications', async t => {
    const server = new WorkerServer()
    t.after(() => server.close())
    const { port1, port2 } = new MessageChannel()
    t.after(() => port1.close())
    process.emit('workerMessage', { type: Protocol.CONNECT, name: 'default', port: port2 }, 0)
    await once(port1, 'message')
    const types: string[] = []
    port1.on('message', (message): void => {
      types.push(message.type)
    })
    for (const [index, type] of [Protocol.SET, Protocol.GET].entries()) {
      const response = once(port1, 'message')
      port1.postMessage({ type, id: index + 1, source: 'client', key: 'a', value: 1 })
      const [message] = await response
      assert.equal(message.type, Protocol.RESPONSE)
      assert.equal(message.id, index + 1)
    }
    assert.deepEqual(types, [Protocol.RESPONSE, Protocol.RESPONSE])
  })

  for (const kind of ['cache', 'memory', 'worker']) {
    test(`${kind} close listener rejections are fatal rather than warnings`, async () => {
      const source = new URL('../src/index.ts', import.meta.url).href
      const script = `
      import { MemoryCache, WorkerServer, createWorkerCache, Protocol } from ${JSON.stringify(source)}
      import { MessageChannel } from 'node:worker_threads'
      let target
      let server
      if (${JSON.stringify(kind)} === 'worker') {
        server = new WorkerServer()
        const { port1, port2 } = new MessageChannel()
        process.emit('workerMessage', { type: Protocol.CONNECT, name: 'default', port: port2 }, 0)
        target = await createWorkerCache({ messagePort: port1 })
      } else {
        target = ${JSON.stringify(kind)} === 'cache' ? new MemoryCache() : new MemoryCache()
      }
      target.onClose(async () => { throw new Error('fatal-listener-rejection') })
      await target.close()
      await server?.close()
    `
      await assert.rejects(promisify(execFile)(process.execPath, ['--input-type=module', '-e', script]), (
        error
      ): boolean => {
        assert.ok(error instanceof Error)
        assert.equal(Reflect.get(error, 'code'), 1)
        assert.match(Reflect.get(error, 'stderr'), /Unhandled 'error' event/)
        assert.match(Reflect.get(error, 'stderr'), /fatal-listener-rejection/)
        return true
      })
    })
  }
})

describe('cache-composition', () => {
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
})

describe('remote-errors', () => {
  interface Host {
    server: WorkerServer
    store: MemoryCache
  }

  async function host (t: TestContext): Promise<Host> {
    const store = new MemoryCache()
    const server = new WorkerServer({ cache: store })
    t.after(() => server.close())
    t.after(() => store.close())
    return { server, store }
  }

  test('the requesting cache receives the cache error code', async t => {
    await host(t)
    const port = attachPort()
    t.after(() => port.close())
    await once(port, 'message')
    port.postMessage({ type: 'unknown', source: 'client', id: 1 })
    const [reply] = await once(port, 'message')
    assert.equal(reply.code, 'MEMORIA_UNKNOWN_MESSAGE')
  })

  test('a request without a source receives a correlated error reply', async t => {
    await host(t)
    const port = attachPort()
    t.after(() => port.close())
    await once(port, 'message')
    port.postMessage({ type: Protocol.GET, id: 7, key: 'a' })
    const [reply] = await once(port, 'message')
    assert.deepEqual([reply.id, reply.type, reply.code], [7, Protocol.ERROR, 'MEMORIA_INVALID_OPTIONS'])
  })

  test('an unreadable request closes only the offending port', async t => {
    const { server } = await host(t)
    const port = attachPort()
    t.after((): void => port.close())
    await once(port, 'message')
    port.postMessage(null)
    await once(port, 'close')
    assert.equal(server.status, 'ready')
    const other = await createWorkerCache({ messagePort: attachPort() })
    t.after((): Promise<void> => other.close())
    assert.equal(await other.get('a'), undefined)
  })

  test('an uncloneable error cause disconnects the caller instead of hanging', async t => {
    const { store } = await host(t)
    t.mock.method(store, 'get', async (): Promise<never> => {
      throw new Error('failed', { cause: () => {} })
    })
    const cache = await createWorkerCache({ messagePort: attachPort() })
    t.after(() => cache.close())
    await assert.rejects(cache.get('key'), { code: 'MEMORIA_DISCONNECTED' })
  })

  test('malformed server frames reject outstanding requests', async t => {
    const { port1, port2 } = new MessageChannel()
    t.after(() => port2.close())
    port2.postMessage({ type: Protocol.READY })
    const cache = await createWorkerCache({ messagePort: port1 })
    t.after(() => cache.close())
    port2.once('message', () => port2.postMessage(null))
    await assert.rejects(cache.get('key'), { code: 'MEMORIA_SERIALIZATION_FAILED' })
  })

  test('a port closed before ready rejects the factory without exposing a cache', async () => {
    const { port1, port2 } = new MessageChannel()
    port2.close()
    await assert.rejects(createWorkerCache({ messagePort: port1 }), { code: 'MEMORIA_CONNECT_FAILED' })
  })

  test('a peer that sends only an error code still produces a usable Error', async t => {
    const { port1, port2 } = new MessageChannel()
    t.after(() => port2.close())
    port2.postMessage({ type: Protocol.READY })
    const cache = await createWorkerCache({ messagePort: port1 })
    t.after(() => cache.close())
    port2.once('message', msg => port2.postMessage({ type: Protocol.ERROR, id: msg.id, code: 'CUSTOM_ERROR' }))
    await assert.rejects(cache.get('a'), { code: 'CUSTOM_ERROR', message: 'The remote cache request failed.' })
  })

  test('removed close listeners do not receive notifications', async t => {
    const { server } = await host(t)
    const cache = await createWorkerCache({ messagePort: attachPort() })
    t.after((): Promise<void> => cache.close())
    const removed = t.mock.fn()
    const remove = cache.onClose(removed)
    remove()
    const done = Promise.withResolvers<void>()
    cache.onClose((): void => done.resolve())
    const timer = setTimeout(() => done.reject(new Error('missing disconnect')), 2000)
    t.after(() => clearTimeout(timer))
    await server.close()
    await done.promise
    assert.equal(removed.mock.callCount(), 0)
  })
})

describe('runtime-transport', () => {
  test('a runtime without postMessageToThread supports supplied ports but rejects thread-ID routing', async (t): Promise<void> => {
    const workerModule = new URL('../src/worker.ts?missing-thread-transport', import.meta.url)
    const workerThreads = `
    export { MessageChannel, MessagePort } from 'node:worker_threads'
    export const postMessageToThread = undefined
  `
    const hook = registerHooks({
      resolve (specifier, context, next) {
        if (specifier === 'node:worker_threads' && context.parentURL === workerModule.href) {
          return { url: `data:text/javascript,${encodeURIComponent(workerThreads)}`, shortCircuit: true }
        }
        return next(specifier, context)
      }
    })
    t.after((): void => hook.deregister())
    const { createWorkerCache } = (await import(workerModule.href)) as typeof ServerModule
    await assert.rejects(createWorkerCache({ threadId: 1 }), {
      code: 'MEMORIA_CONNECT_FAILED',
      message: /postMessageToThread is unavailable/
    })
    const local = createMemoryCache()
    t.after(() => local.close())
    assert.equal(local.status, 'ready')

    const { port1, port2 } = new MessageChannel()
    t.after(() => port2.close())
    port2.postMessage({ type: 'plt.memoria.ready' })
    const remote = await createWorkerCache({ messagePort: port1 })
    t.after(() => remote.close())
    assert.equal(remote.status, 'ready')
  })
})

describe('worker cache options and pagination', () => {
  test('invalid connection options reject before allocating a port', t => {
    for (const options of [
      {},
      { threadId: -1 },
      { threadId: 1, connectTimeout: -1 },
      { threadId: 1, requestTimeout: 0.5 }
    ]) {
      assert.throws(() => new WorkerCache(options), { code: 'MEMORIA_INVALID_OPTIONS' })
    }
    const { port1, port2 } = new MessageChannel()
    t.after(() => {
      port1.close()
      port2.close()
    })
    assert.throws(() => new WorkerCache({ messagePort: port1, name: 'invalid' }), { code: 'MEMORIA_INVALID_OPTIONS' })
    assert.throws(() => new WorkerCache({ threadId: 1, messagePort: port1 }), { code: 'MEMORIA_INVALID_OPTIONS' })
  })

  test('remote tag iterators page entries and validate iterator bounds', async t => {
    const server = await createWorkerServer()
    const cache = await createWorkerCache<number>({ messagePort: attachPort() })
    t.after(async () => {
      await cache.close()
      await server.close()
    })
    await cache.set('a', 1, { tags: ['tag'] })
    await cache.set('b', 2, { tags: ['tag'] })
    await cache.updateValidity('a', Date.now() + 60_000)
    assert.deepEqual(await cache.list(), ['a', 'b'])
    assert.deepEqual(await Array.fromAsync(cache.listByTagsIterator(['tag'], { batchSize: 1 })), ['a', 'b'])
    assert.deepEqual(await cache.list({ offset: 1, limit: 1 }), ['b'])
    for (const options of [{ batchSize: 0 }, { offset: -1 }]) {
      await assert.rejects(cache.listIterator(options).next(), { code: 'MEMORIA_INVALID_OPTIONS' })
    }
  })
})
