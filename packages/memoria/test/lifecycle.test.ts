import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { MessageChannel } from 'node:worker_threads'
import { Cache, Provider, Server, type CacheEvent, type Request } from '../src/index.ts'
import { Protocol } from '../src/shared.ts'
import { attachPort } from './ports.ts'

class GateProvider extends Provider {
  started: PromiseWithResolvers<void>
  release: PromiseWithResolvers<void>

  constructor () {
    super()
    this.started = Promise.withResolvers()
    this.release = Promise.withResolvers()
  }

  protected override async handle (message: Request, peer: string): Promise<unknown> {
    if (message.type === 'test.wait') {
      this.started.resolve()
      await this.release.promise
      return peer
    }
    return super.handle(message, peer)
  }
}

test('close drains custom requests and rejects new ones', async t => {
  const provider = new GateProvider()
  const server = new Server({ provider })
  const cache = new Cache({ provider })
  t.after(() => provider.close())
  t.after(() => server.close())
  t.after((): Promise<void> => cache.close())
  await server.start()
  const remote = new Cache({ messagePort: attachPort() })
  t.after(() => remote.close())
  await remote.connect()
  const pending = remote['request']('test.wait')
  await provider.started.promise
  const draining = remote.close()
  try {
    await assert.rejects(remote.get('key'), { code: 'MEMORIA_CLOSED' })
    assert.equal(remote.status, 'closing')
  } finally {
    provider.release.resolve()
  }
  assert.equal(await pending, remote.id)
  await draining
  await assert.rejects(cache['request']('unknown'), { code: 'MEMORIA_UNKNOWN_MESSAGE' })
  await cache.close()
  assert.equal(provider.status, 'ready')
})

test('connect and request timeouts have distinct codes', async t => {
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  const cache = new Cache({ messagePort: port1, connectTimeout: 20, requestTimeout: 20 })
  t.after(() => cache.close())
  await assert.rejects(cache.connect(), { code: 'MEMORIA_CONNECT_FAILED' })
  assert.equal(cache.status, 'initializing')

  port2.postMessage({ type: Protocol.READY })
  await cache.connect()
  await assert.rejects(cache.get('key'), { code: 'MEMORIA_TIMEOUT' })
})

test('losing the server rejects an in-flight request and prevents reuse', async t => {
  const { port1, port2 } = new MessageChannel()
  const cache = new Cache({ messagePort: port1 })
  t.after(() => cache.close())
  port2.postMessage({ type: Protocol.READY })
  port2.once('message', msg => {
    assert.equal(msg.type, Protocol.GET)
    assert.equal(msg.source, cache.id)
    port2.close()
  })
  await cache.connect()
  const disconnected = Promise.withResolvers<Error | undefined>()
  cache.onClose(disconnected.resolve)
  await assert.rejects(cache.get('missing'), { code: 'MEMORIA_DISCONNECTED' })
  const error = await disconnected.promise
  assert.ok(error && 'code' in error)
  assert.equal(error.code, 'MEMORIA_DISCONNECTED')
  assert.equal(cache.status, 'closed')
  await assert.rejects(cache.connect(), { code: 'MEMORIA_CLOSED' })
})

test('a remote cache transitions to ready and notifies voluntary close once', async t => {
  const { port1, port2 } = new MessageChannel()
  const cache = new Cache({ messagePort: port1 })
  t.after(() => cache.close())
  t.after(() => port2.close())

  const onClose = t.mock.fn()
  cache.onClose((error): void => onClose(cache.status, error))

  const connecting = cache.connect()
  assert.equal(cache.connect(), connecting)
  assert.equal(cache.status, 'initializing')
  assert.equal(onClose.mock.callCount(), 0)
  port2.postMessage({ type: Protocol.READY })
  await connecting
  assert.equal(cache.status, 'ready')

  const closing = cache.close()
  assert.equal(cache.close(), closing)
  await closing
  assert.equal(cache.status, 'closed')
  assert.deepEqual(
    onClose.mock.calls.map((call): unknown[] => call.arguments),
    [['closed', undefined]]
  )
})

test('renewal reschedules cleanup and each expired entry emits its own event', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const cache = new Cache()
  t.after(() => cache.close())
  const events: CacheEvent[] = []
  cache.subscribe((event): void => {
    events.push(event)
  })
  await cache.set('late', 1, { ttl: 200 })
  await cache.set('early', 2, { ttl: 50 })
  await cache.set('middle', 3, { ttl: 100 })
  await cache.set('child', 4, { parentIds: ['early'] })
  await cache.updateValidity('early', 1300)
  await cache.delete('middle')
  events.length = 0
  for (const delta of [50, 150, 100]) {
    t.mock.timers.tick(delta)
    await setImmediate()
  }
  assert.deepEqual(
    events.map(e => [e.type, e.id]),
    [
      ['expire', 'child'],
      ['expire', 'late'],
      ['expire', 'early']
    ]
  )
  assert.ok(events.every(e => e.source !== cache.id))
  assert.deepEqual(await cache.list({ expired: true }), [])
})
