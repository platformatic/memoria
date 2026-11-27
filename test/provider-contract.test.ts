import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import {
  Cache,
  Provider,
  kCreateProvider,
  kClose,
  kInitialize,
  kDelete,
  kLimitValidity,
  kSweep,
  kWrite,
  type CacheEvent
} from '../src/index.ts'

async function local (t: TestContext) {
  const provider = new Provider()
  await provider.initialize()
  const cache = new Cache({ provider })
  await cache.initialize()
  t.after(() => cache.close())
  t.after(() => provider.close())
  return { provider, cache }
}

test('calling the cache before initialize rejects', async () => {
  await assert.rejects(new Cache().get('a'), { code: 'MEMORIA_NOT_INITIALIZED' })
})

test('closing after failed initialization releases the owned provider exactly once', async t => {
  const provider = new Provider()
  const cause = new Error('startup failed')
  t.mock.method(provider, kInitialize, () => {
    throw cause
  })
  const close = t.mock.method(provider, kClose)
  const cache = new Cache()
  t.mock.method(cache, kCreateProvider, () => provider)
  await assert.rejects(cache.initialize(), { code: 'MEMORIA_INITIALIZATION_FAILED', cause })
  assert.equal(close.mock.callCount(), 0)
  await cache.close()
  assert.equal(close.mock.callCount(), 1)
})

test('close reports a resource failure with its original cause', async t => {
  const provider = new Provider()
  const cause = new Error('shutdown failed')
  t.mock.method(provider, kClose, () => {
    throw cause
  })
  await assert.rejects(provider.close(), { code: 'MEMORIA_CLOSE_FAILED', cause })
})

test('invalid TTL rejects a rewrite without changing its previous value', async t => {
  const { cache } = await local(t)
  await cache.set('key', 1)
  await assert.rejects(cache.set('key', 2, { ttl: -1 }), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.equal((await cache.get('key'))?.value, 1)
})

test('validity updates reject fractional timestamps and ignore missing entries', async t => {
  const { cache } = await local(t)
  await assert.rejects(cache.updateValidity('a', 0.5), { code: 'MEMORIA_INVALID_OPTIONS' })
  await cache.updateValidity('a', null)
  assert.deepEqual(await cache.list(), [])
})

test('changing a parent deadline cannot lengthen a shorter-lived child', async t => {
  const { cache } = await local(t)
  await cache.set('p', 0)
  await cache.set('c', 1, { ttl: 30000, parentIds: ['p'] })
  const previous = await cache.get('c')
  await cache.updateValidity('p', Date.now() + 60000)
  await cache.updateValidity('c', previous!.expiresAt)
  assert.equal((await cache.get('c'))?.expiresAt, previous!.expiresAt)
})

test('extension-initiated validity and deletion events default to the provider identity', async t => {
  const { cache, provider } = await local(t)
  await cache.set('a', 1)
  const events: CacheEvent[] = []
  cache.subscribe(event => events.push(event))
  await provider[kLimitValidity]('a', Date.now() + 60000, { reason: 'limit', visited: new Set(), target: 'a' })
  await provider[kDelete]('a', { reason: 'delete', visited: new Set(), target: 'a' })
  assert.deepEqual(
    events.map(e => [e.type, e.source]),
    [
      ['updateValidity', provider.id],
      ['delete', provider.id]
    ]
  )
})

test('overlapping writes remove superseded tag and parent references', async t => {
  const { provider, cache } = await local(t)
  await cache.set('key', 1, { tags: ['old'], parentIds: ['before'] })
  const entry = (await cache.get('key'))!
  await provider[kWrite]({ ...entry, tags: ['new'], parentIds: ['after'] })
  assert.deepEqual(await cache.children('before'), [])
  assert.deepEqual(await cache.listByTags(['old']), [])
  assert.equal((await cache.children('after', { withValues: true }))[0].value, 1)
})

test('extending a persistent entry to infinity emits no change', async t => {
  const { cache } = await local(t)
  await cache.set('a', 1)
  cache.subscribe(() => assert.fail('unchanged deadline emitted an event'))
  await cache.updateValidity('a', null)
  assert.equal((await cache.get('a'))?.expiresAt, null)
})

test('background expiry failures are reported to the host', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1 })
  const { cache, provider } = await local(t)
  const cause = new Error('storage extension failed')
  t.mock.method(provider, kSweep, async () => {
    throw cause
  })
  const warn = t.mock.method(process, 'emitWarning', () => {})
  await cache.set('a', 1, { ttl: 10 })
  t.mock.timers.tick(10)
  await setImmediate()
  assert.deepEqual(
    warn.mock.calls.map(call => call.arguments),
    [[cause]]
  )
})

for (const options of [{ offset: -1 }, { batchSize: 0 }]) {
  test(`iterator rejects ${JSON.stringify(options)} before fetching a page`, async t => {
    const { cache } = await local(t)
    await assert.rejects(cache.listIterator(options).next(), { code: 'MEMORIA_INVALID_OPTIONS' })
  })
}
