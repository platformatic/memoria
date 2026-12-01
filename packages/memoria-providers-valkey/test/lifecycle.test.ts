import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { Cluster, Redis } from 'iovalkey'
import { createCache, Protocol } from '@platformatic/memoria'
import { createValkeyProvider, createValkeyServer, ValkeyProvider } from '../src/index.ts'
import { mockDriver, storedEntry } from './driver.ts'

test('unsupported commands and ended connections reject factory setup', async t => {
  mockDriver(t)
  const probe = t.mock.method(Redis.prototype, 'call', async () => [null])
  await assert.rejects(createValkeyProvider({ prefix: 'probe' }), { code: 'MEMORIA_STORAGE_ERROR', message: /HSETEX/ })
  probe.mock.restore()
  t.mock.method(Redis.prototype, 'connect', async function (this: Redis): Promise<void> {
    this.emit('end')
  })
  await assert.rejects(createValkeyProvider({ prefix: 'ended' }), {
    code: 'MEMORIA_STORAGE_ERROR',
    message: /ended before it was ready/
  })
})

for (const cluster of [false, true]) {
  test(`capability-probe ACL restrictions reject setup and release connections (cluster: ${cluster})`, async t => {
    const driver = mockDriver(t, 2)
    const cause = Object.assign(new Error('NOPERM command probe denied'), { name: 'ReplyError' })
    const probe = t.mock.method(Redis.prototype, 'call', async function (this: Redis): Promise<unknown> {
      // A single denied primary must reject the entire cluster setup.
      if (!cluster || this === driver.nodes[1]) {
        throw cause
      }
      return [{}]
    })
    const disconnect = t.mock.method(cluster ? Cluster.prototype : Redis.prototype, 'disconnect')
    await assert.rejects(
      createValkeyProvider({
        prefix: 'restricted',
        tracking: 'pubsub',
        ...(cluster ? { nodes: [{ host: 'localhost', port: 7001 }] } : {})
      }),
      { code: 'MEMORIA_STORAGE_ERROR', cause }
    )
    assert.deepEqual(
      probe.mock.calls.map(call => call.arguments),
      Array.from({ length: cluster ? 2 : 1 }, () => ['COMMAND', 'INFO', 'HSETEX'])
    )
    assert.equal(disconnect.mock.callCount(), 1)
    assert.equal(disconnect.mock.calls[0].this, cluster ? driver.clusters[0] : driver.clients[0])
    assert.equal(driver.subscribers.length, 0)
  })
}

test('a provider can retry connection setup and rejects operations before readiness and after close', async t => {
  mockDriver(t)
  const provider = new ValkeyProvider({ prefix: 'retry' })
  await assert.rejects(provider.dispatch({ type: Protocol.GET, key: 'a' }, 'client'), { code: 'MEMORIA_NOT_CONNECTED' })
  const cause = new Error('temporary probe failure')
  t.mock.method(
    Redis.prototype,
    'call',
    async (): Promise<never> => {
      throw cause
    },
    { times: 1 }
  )
  await assert.rejects(provider.connect(), { code: 'MEMORIA_STORAGE_ERROR', cause })
  const connecting = provider.connect()
  assert.equal(provider.connect(), connecting)
  await connecting
  await provider.connect()
  await provider.close()
  await assert.rejects(provider.connect(), { code: 'MEMORIA_CLOSED' })
  await assert.rejects(provider.dispatch({ type: Protocol.GET, key: 'a' }, 'client'), { code: 'MEMORIA_CLOSED' })
  assert.throws(() => provider.subscribe(() => {}), { code: 'MEMORIA_CLOSED' })
  assert.throws(() => provider.onClose(() => {}), { code: 'MEMORIA_CLOSED' })
})

test('closing during subscription setup prevents late readiness', async t => {
  mockDriver(t)
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<number>()
  t.mock.method(Redis.prototype, 'subscribe', () => {
    started.resolve()
    return release.promise
  })
  const provider = new ValkeyProvider({ prefix: 'closing', tracking: 'pubsub' })
  const connecting = assert.rejects(provider.connect(), { code: 'MEMORIA_CLOSED' })
  await started.promise
  const closing = provider.close()
  assert.equal(provider.status, 'closing')
  release.resolve(1)
  await Promise.all([connecting, closing])
  assert.equal(provider.status, 'closed')
})

test('close listeners can unsubscribe and failures do not suppress later listeners', async t => {
  mockDriver(t)
  const provider = await createValkeyProvider({ prefix: 'listeners' })
  const warn = t.mock.method(process, 'emitWarning', (): void => {})
  const cause = new Error('close listener failed')
  const removed = t.mock.fn()
  provider.onClose(removed)()
  provider.onClose((): never => {
    throw cause
  })
  const closed = t.mock.fn()
  provider.onClose(closed)
  await provider.close()
  assert.equal(removed.mock.callCount(), 0)
  assert.deepEqual(closed.mock.calls[0].arguments, [undefined])
  assert.equal(warn.mock.calls[0].arguments[0], cause)
})

test('cluster refresh invalidates local copies when primaries leave and ignores stale refreshes after close', async t => {
  const driver = mockDriver(t, 2)
  driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 1))
  const provider = await createValkeyProvider({ prefix: 'cache', nodes: [{ host: 'localhost', port: 7001 }] })
  const cache = createCache({ provider })
  const disconnect = t.mock.method(driver.subscribers[1], 'disconnect')
  driver.nodes.pop()
  driver.clusters[0].emit('refresh')
  await setImmediate()
  assert.equal(disconnect.mock.callCount(), 1)
  await provider.close()
  driver.clusters[0].emit('refresh')
  await cache.close()
})

test('cluster reconciliation failures warn and late readiness cannot reactivate a removed primary', async t => {
  const driver = mockDriver(t, 1)
  const provider = await createValkeyProvider({ prefix: 'refresh', nodes: [{ host: 'localhost', port: 7001 }] })
  t.after(() => provider.close())
  const cause = new Error('duplicate subscription failed')
  const extra = new Redis({ lazyConnect: true })
  t.mock.method(extra, 'duplicate', (): never => {
    throw cause
  })
  const warn = t.mock.method(process, 'emitWarning', (): void => {})
  driver.nodes.push(extra)
  driver.clusters[0].emit('refresh')
  await setImmediate()
  assert.equal(warn.mock.calls[0].arguments[0], cause)
})

test('a removed primary ignores an outstanding subscription acknowledgment', async t => {
  const driver = mockDriver(t, 1)
  const provider = await createValkeyProvider({
    prefix: 'removed',
    nodes: [{ host: 'localhost', port: 7001 }],
    tracking: 'pubsub'
  })
  t.after(() => provider.close())
  const warn = t.mock.method(process, 'emitWarning', (): void => {})
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<number>()
  t.mock.method(Redis.prototype, 'subscribe', () => {
    started.resolve()
    return release.promise
  })
  driver.nodes.push(new Redis({ lazyConnect: true }))
  driver.clusters[0].emit('refresh')
  await started.promise
  driver.nodes.pop()
  driver.clusters[0].emit('refresh')
  release.resolve(1)
  await setImmediate()
  assert.ok(
    warn.mock.calls.some(
      call =>
        call.arguments[0] instanceof Error &&
        'code' in call.arguments[0] &&
        call.arguments[0].code === 'MEMORIA_STORAGE_ERROR'
    )
  )
  await provider.close()
})

test('connection cleanup failures warn without replacing the setup failure', async t => {
  mockDriver(t)
  const setup = new Error('capability probe failed')
  const cleanup = new Error('socket cleanup failed')
  t.mock.method(Redis.prototype, 'call', async (): Promise<never> => {
    throw setup
  })
  t.mock.method(Redis.prototype, 'disconnect', (): never => {
    throw cleanup
  })
  const warn = t.mock.method(process, 'emitWarning', (): void => {})
  await assert.rejects(createValkeyProvider({ prefix: 'cleanup' }), { code: 'MEMORIA_STORAGE_ERROR', cause: setup })
  assert.equal(warn.mock.calls[0].arguments[0], cleanup)
})

test('server setup failure cleans up a created Valkey provider but not a borrowed one', async t => {
  mockDriver(t)
  const borrowed = await createValkeyProvider({ prefix: 'borrowed' })
  const cause = new Error('server listener registration failed')
  t.mock.method(process, 'on', (): never => {
    throw cause
  })
  await assert.rejects(createValkeyServer({ name: 'borrowed', provider: borrowed }), {
    code: 'MEMORIA_INITIALIZATION_FAILED',
    cause
  })
  assert.equal(borrowed.status, 'ready')
  await assert.rejects(createValkeyServer({ name: 'owned', prefix: 'owned' }), {
    code: 'MEMORIA_INITIALIZATION_FAILED',
    cause
  })
  await borrowed.close()
})
