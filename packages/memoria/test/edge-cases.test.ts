import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { MessageChannel } from 'node:worker_threads'
import { Cache, Provider, WorkerProvider, createWorkerCache } from '../src/index.ts'
import { Protocol } from '../src/shared.ts'
import { isValidName } from '../src/validators.ts'

test('the validators entry point exposes name validation', (): void => {
  assert.equal(isValidName('valid:name'), true)
  assert.equal(isValidName('invalid::name'), false)
})

test('a local cache supports tag iteration and rejects late subscribers', async (): Promise<void> => {
  const cache = new Cache()
  try {
    assert.equal('connect' in cache, false)
    await cache.set('a', 1, { tags: ['tag'] })
    assert.deepEqual(await Array.fromAsync(cache.listByTagsIterator(['tag'])), ['a'])
  } finally {
    await cache.close()
  }
  assert.throws((): unknown => cache.subscribe((): void => {}), { code: 'MEMORIA_CLOSED' })
  assert.throws((): unknown => cache.onClose((): void => {}), { code: 'MEMORIA_CLOSED' })
})

test('remote subscription waits for readiness before sending a message', async (t): Promise<void> => {
  const { port1, port2 } = new MessageChannel()
  t.after((): void => {
    port1.close()
    port2.close()
  })
  const messages: unknown[] = []
  port2.on('message', (message): void => {
    messages.push(message.type)
  })
  const connecting = createWorkerCache({ messagePort: port1 })
  await setImmediate()
  assert.deepEqual(messages, [])
  port2.postMessage({ type: Protocol.READY })
  const cache = await connecting
  const subscription = once(port2, 'message')
  cache.subscribe((): void => {})
  await subscription
  assert.deepEqual(messages, [Protocol.SUBSCRIBE])
  await cache.close()
})

test('a cache construction failure releases an already connected worker provider', async (t): Promise<void> => {
  const cause = new Error('close subscription failed')
  t.mock.method(WorkerProvider.prototype, 'onClose', (): never => {
    throw cause
  })
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  const closed = once(port2, 'close')
  port2.postMessage({ type: Protocol.READY })
  await assert.rejects(createWorkerCache({ messagePort: port1 }), cause)
  await closed
})

test('a provider rejects subscribers and ignores a late timer after close', async (t): Promise<void> => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1 })
  const schedule = t.mock.method(globalThis, 'setTimeout')
  const provider = new Provider()
  const listener = (): void => {}
  await provider.dispatch({ type: Protocol.SET, key: 'entry', value: 1, options: { ttl: 10 } }, 'source')
  const callback = schedule.mock.calls[0].arguments[0]
  await provider.close()
  assert.throws((): unknown => provider.subscribe(listener), { code: 'MEMORIA_CLOSED' })
  await callback()
  assert.equal(provider.status, 'closed')
  assert.equal(schedule.mock.callCount(), 1)
})

test('throwing cache and provider listeners warn without interrupting writes', async (t): Promise<void> => {
  const warn = t.mock.method(process, 'emitWarning', (): void => {})
  const cacheFailure = new Error('cache listener failed')
  const providerFailure = new Error('provider listener failed')
  const provider = new Provider()
  const cache = new Cache({ provider })
  t.after(async (): Promise<void> => {
    await cache.close()
    await provider.close()
  })
  cache.subscribe(async (): Promise<never> => {
    throw cacheFailure
  })
  provider.subscribe((): never => {
    throw providerFailure
  })

  await cache.set('a', 1)
  assert.equal((await cache.get('a'))?.value, 1)
  const warnings = warn.mock.calls.map((call): unknown => call.arguments[0])
  assert.equal(warnings.length, 2)
  assert.ok(warnings.includes(cacheFailure))
  assert.ok(warnings.includes(providerFailure))
})
