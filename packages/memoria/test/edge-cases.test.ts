import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import { Cache, MemoryProvider, WorkerProvider, createWorkerCache } from '../src/index.ts'
import { Protocol } from '../src/shared.ts'
import { isValidName } from '../src/validators.ts'

test('the validators entry point exposes name validation', (): void => {
  assert.equal(isValidName('valid:name'), true)
  assert.equal(isValidName('invalid::name'), false)
})

test('a local cache supports tag iteration and rejects late close listeners', async (): Promise<void> => {
  const cache = new Cache()
  try {
    assert.equal('connect' in cache, false)
    await cache.set('a', 1, { tags: ['tag'] })
    assert.deepEqual(await Array.fromAsync(cache.listByTagsIterator(['tag'])), ['a'])
  } finally {
    await cache.close()
  }
  assert.throws((): unknown => cache.onClose((): void => {}), { code: 'MEMORIA_CLOSED' })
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

test('a provider rejects close listeners and ignores a late timer after close', async (t): Promise<void> => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1 })
  const schedule = t.mock.method(globalThis, 'setTimeout')
  const provider = new MemoryProvider()
  const listener = (): void => {}
  await provider.dispatch({ type: Protocol.SET, key: 'entry', value: 1, options: { ttl: 10 } }, 'source')
  const callback = schedule.mock.calls[0].arguments[0]
  await provider.close()
  assert.throws(() => provider.onClose(listener), { code: 'MEMORIA_CLOSED' })
  await callback()
  assert.equal(provider.status, 'closed')
  assert.equal(schedule.mock.callCount(), 1)
})
