import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { MessageChannel } from 'node:worker_threads'
import { Cache, Provider, Server, kHandle, kRequest, type CacheEvent, type Request } from '../src/index.ts'
import { Protocol } from '../src/protocol.ts'

class GateProvider extends Provider {
  started: PromiseWithResolvers<void>
  release: PromiseWithResolvers<void>

  constructor () {
    super()
    this.started = Promise.withResolvers()
    this.release = Promise.withResolvers()
  }

  override async [kHandle] (message: Request, peer: string) {
    if (message.type === 'test.wait') {
      this.started.resolve()
      await this.release.promise
      return peer
    }
    return super[kHandle](message, peer)
  }
}

test('close drains custom requests and rejects new ones', async t => {
  const provider = new GateProvider()
  const server = new Server({ provider })
  const cache = new Cache({ provider })
  t.after(() => provider.close())
  t.after(() => server.close())
  await assert.rejects(cache.initialize(), { code: 'MEMORIA_NOT_INITIALIZED' })
  await provider.initialize()
  await server.initialize()
  const remote = new Cache({ messagePort: server.connect() })
  await Promise.all([cache.initialize(), remote.initialize()])
  t.after(() => remote.close())
  const pending = remote[kRequest]('test.wait')
  await provider.started.promise
  const draining = remote.close()
  await assert.rejects(remote.get('key'), { code: 'MEMORIA_CLOSED' })
  provider.release.resolve()
  assert.equal(await pending, remote.id)
  await draining
  await assert.rejects(cache[kRequest]('unknown'), { code: 'MEMORIA_UNKNOWN_MESSAGE' })
  await cache.close()
  assert.ok(provider.initialized)
})

test('connect and request timeouts have distinct codes', async t => {
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  const cache = new Cache({ messagePort: port1, connectTimeout: 20, requestTimeout: 20 })
  t.after(() => cache.close())
  await assert.rejects(cache.initialize(), { code: 'MEMORIA_CONNECT_FAILED' })
  assert.equal(cache.initialized, false)

  port2.postMessage({ type: Protocol.READY })
  await cache.initialize()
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
  await cache.initialize()
  const disconnected = Promise.withResolvers<Error>()
  cache.onDisconnect(disconnected.resolve)
  await assert.rejects(cache.get('missing'), { code: 'MEMORIA_DISCONNECTED' })
  assert.equal((await disconnected.promise).message, 'MEMORIA_DISCONNECTED')
  await assert.rejects(cache.initialize(), { code: 'MEMORIA_CLOSED' })
})

test('renewal reschedules cleanup and each expired entry emits its own event', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const cache = new Cache()
  await cache.initialize()
  t.after(() => cache.close())
  const events: CacheEvent[] = []
  cache.subscribe(e => events.push(e))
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
