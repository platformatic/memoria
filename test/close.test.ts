import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Cache, MemoriaError, Provider, kClose, kCreateProvider } from '../src/index.ts'

test('a failing unsubscribe does not skip or repeat owned provider cleanup', async t => {
  const provider = new Provider()
  const failure = new Error('unsubscribe failed')
  const unsubscribe = t.mock.fn(() => {
    throw failure
  })
  t.mock.method(provider, 'subscribe', () => unsubscribe)
  const close = t.mock.method(provider, kClose)
  const cache = new Cache()
  t.mock.method(cache, kCreateProvider, () => provider)
  await cache.initialize()
  cache.subscribe(() => {})

  const closing = cache.close()
  assert.equal(cache.close(), closing)
  await assert.rejects(closing, error => error instanceof MemoriaError && error.cause === failure)
  assert.equal(close.mock.callCount(), 1)
  assert.equal(unsubscribe.mock.callCount(), 1)
})

test('a sync failure and a later async close rejection retain both original causes', async t => {
  const provider = new Provider()
  const sync = new Error('unsubscribe failed')
  const asyncFailure = new Error('driver shutdown failed')
  const deferred = Promise.withResolvers<void>()
  t.mock.method(provider, 'subscribe', () => () => {
    throw sync
  })
  t.mock.method(provider, kClose, async () => {
    await deferred.promise
    throw asyncFailure
  })
  const cache = new Cache()
  t.mock.method(cache, kCreateProvider, () => provider)
  await cache.initialize()
  cache.subscribe(() => {})

  const closing = cache.close()
  deferred.resolve()
  await assert.rejects(closing, error => {
    assert.ok(error instanceof MemoriaError && error.code === 'MEMORIA_CLOSE_FAILED')
    assert.ok(error.cause instanceof AggregateError)
    assert.equal(error.cause.errors.length, 2)
    assert.equal(error.cause.errors[0], sync)
    assert.equal(error.cause.errors[1], asyncFailure)
    return true
  })
})
