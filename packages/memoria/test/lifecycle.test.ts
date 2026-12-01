import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { MessageChannel } from 'node:worker_threads'
import { Cache, Provider, Server, createWorkerCache, type CacheEvent } from '../src/index.ts'
import type { ProviderOperation, ProviderResult } from '../src/types.ts'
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

  override async dispatch<O extends ProviderOperation> (
    operation: O,
    source: string
  ): Promise<ProviderResult<unknown, O>> {
    if (operation.type === Protocol.GET && operation.key === 'wait') {
      this.started.resolve()
      await this.release.promise
    }
    return super.dispatch(operation, source)
  }
}

test('close drains pending requests and rejects new ones', async t => {
  const provider = new GateProvider()
  const server = new Server({ provider })
  const cache = new Cache({ provider })
  t.after(() => provider.close())
  t.after(() => server.close())
  t.after((): Promise<void> => cache.close())
  const remote = await createWorkerCache({ messagePort: attachPort() })
  t.after(() => remote.close())
  const pending = remote.get('wait')
  await provider.started.promise
  const draining = remote.close()
  try {
    await assert.rejects(remote.get('key'), { code: 'MEMORIA_CLOSED' })
    assert.equal(remote.status, 'closing')
  } finally {
    provider.release.resolve()
  }
  assert.equal(await pending, undefined)
  await draining
  await assert.rejects(provider.dispatch({ type: 'unknown' } as unknown as ProviderOperation, cache.id), {
    code: 'MEMORIA_UNKNOWN_MESSAGE'
  })
  await cache.close()
  assert.equal(provider.status, 'ready')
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
