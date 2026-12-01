import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { MessageChannel } from 'node:worker_threads'
import {
  createCache,
  createProvider,
  createWorkerProvider,
  createWorkerCache,
  Provider,
  WorkerProvider,
  Server,
  Protocol,
  type ProviderAPI,
  type ProviderOperation,
  type ProviderResult
} from '../src/index.ts'

test('duplicate unsubscriptions are harmless for cache and worker provider listeners', async t => {
  const { port1, port2 } = new MessageChannel()
  port2.postMessage({ type: Protocol.READY })
  const provider = await createWorkerProvider({ messagePort: port1 })
  const cache = createCache({ provider })
  t.after(() => port2.close())
  t.after(() => provider.close())
  t.after(() => cache.close())
  const unsubscribe = cache.subscribe(() => {})
  const direct = provider.subscribe(() => {})
  unsubscribe()
  unsubscribe()
  direct()
  direct()
  await provider.close()
  await assert.rejects(provider.dispatch({ type: Protocol.GET, key: 'a' }, 'client'), { code: 'MEMORIA_CLOSED' })
  assert.throws(() => provider.subscribe(() => {}), { code: 'MEMORIA_CLOSED' })
  assert.throws(() => provider.onClose(() => {}), { code: 'MEMORIA_CLOSED' })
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

test('a provider wraps a failure while releasing its in-memory collections', async t => {
  const provider = createProvider()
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
  await assert.rejects(provider.close(), { code: 'MEMORIA_CLOSE_FAILED', cause })
  assert.equal(provider.status, 'closed')
})

test('background expiration reports dependency failures and suppresses warnings during shutdown', async t => {
  for (const closeDuringFailure of [false, true]) {
    const provider = new Provider({ ttl: 1 })
    const schedule = t.mock.method(globalThis, 'setTimeout')
    await provider.dispatch({ type: Protocol.SET, key: 'entry', value: 1 }, 'client')
    const callback = schedule.mock.calls[0].arguments[0]
    schedule.mock.restore()
    const cause = new Error('clock failed')
    const warn = t.mock.method(process, 'emitWarning', (): void => {})
    const clock = t.mock.method(Date, 'now', (): never => {
      if (closeDuringFailure) {
        provider.close().catch(assert.fail)
      }
      throw cause
    })
    await callback()
    clock.mock.restore()
    await provider.close()
    assert.equal(warn.mock.callCount(), closeDuringFailure ? 0 : 1)
    warn.mock.restore()
  }
})

test('worker cleanup preserves a failing port close and still notifies listeners', async t => {
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  port2.postMessage({ type: Protocol.READY })
  const provider = await createWorkerProvider({ messagePort: port1 })
  const close = port1.close.bind(port1)
  const cause = new Error('port cleanup failed')
  t.mock.method(port1, 'close', (): never => {
    close()
    throw cause
  })
  const observed = t.mock.fn()
  provider.onClose(observed)
  await assert.rejects(provider.close(), { code: 'MEMORIA_CLOSE_FAILED', cause })
  assert.equal(observed.mock.calls[0].arguments[0].cause, cause)
})

test('closing a worker provider during its readiness event cannot expose a ready connection', async t => {
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  const provider = new WorkerProvider({ messagePort: port1 })
  port1.once('message', () => {
    provider.close().catch(assert.fail)
  })
  const connecting = assert.rejects(provider.connect(), { code: 'MEMORIA_CONNECT_FAILED' })
  port2.postMessage({ type: Protocol.READY })
  await connecting
  await provider.close()
})

test('worker listener failures are warnings, and removing close listeners prevents callbacks', async t => {
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  port2.postMessage({ type: Protocol.READY })
  const provider = await createWorkerProvider({ messagePort: port1 })
  const cause = new Error('worker listener failed')
  const warn = t.mock.method(process, 'emitWarning', (): void => {})
  provider.subscribe((): never => {
    throw cause
  })
  const removed = t.mock.fn()
  provider.onClose(removed)()
  const event = once(port1, 'message')
  port2.postMessage({ type: Protocol.EVENT, event: { type: 'create', id: 'a', source: 'peer' } })
  await event
  await provider.close()
  assert.equal(warn.mock.calls[0].arguments[0], cause)
  assert.equal(removed.mock.callCount(), 0)
})

test('a server ignores requests arriving while an accepted operation is draining', async t => {
  const inner = createProvider()
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  let calls = 0
  const provider: ProviderAPI = {
    get status () {
      return inner.status
    },
    async dispatch<O extends ProviderOperation> (operation: O, source: string): Promise<ProviderResult<unknown, O>> {
      calls++
      started.resolve()
      await release.promise
      return inner.dispatch(operation, source)
    },
    subscribe: inner.subscribe.bind(inner),
    onClose: inner.onClose.bind(inner),
    close: inner.close.bind(inner)
  }
  const server = new Server({ provider })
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
  const server = new Server()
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
