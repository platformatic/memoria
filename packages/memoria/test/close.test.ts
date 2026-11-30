import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Cache, Provider, type Unsubscribe } from '../src/index.ts'

test('a failing unsubscribe reports its cause and is not repeated on close', async (t): Promise<void> => {
  const provider = new Provider()
  t.after((): Promise<void> => provider.close())
  const failure = new Error('unsubscribe failed')
  const unsubscribe = t.mock.fn((): never => {
    throw failure
  })
  t.mock.method(provider, 'subscribe', (): Unsubscribe => unsubscribe)
  const cache = new Cache({ provider })
  cache.subscribe((): void => {})

  const closing = cache.close()
  assert.equal(cache.close(), closing)
  await assert.rejects(closing, { code: 'MEMORIA_CLOSE_FAILED', cause: failure })
  assert.equal(cache.status, 'closed')
  assert.equal(provider.status, 'ready')
  assert.equal(unsubscribe.mock.callCount(), 1)
})

test('a cache waits for its owned provider and reports an asynchronous cleanup failure', async (t): Promise<void> => {
  const cause = new Error('provider shutdown failed')
  const started = Promise.withResolvers<void>()
  const deferred = Promise.withResolvers<void>()
  const closeProvider = t.mock.method(Provider.prototype, 'close', async (): Promise<never> => {
    started.resolve()
    await deferred.promise
    throw cause
  })
  const cache = new Cache()
  const closed = t.mock.fn()
  cache.onClose(closed)

  const closing = cache.close()
  const failed = assert.rejects(closing, { code: 'MEMORIA_CLOSE_FAILED', cause })
  await started.promise
  try {
    assert.equal(cache.status, 'closing')
    assert.equal(closed.mock.callCount(), 0)
    assert.equal(cache.close(), closing)
  } finally {
    deferred.resolve()
    await failed
  }
  assert.equal(cache.status, 'closed')
  assert.equal(closeProvider.mock.callCount(), 1)
  assert.equal(closed.mock.callCount(), 1)
})
