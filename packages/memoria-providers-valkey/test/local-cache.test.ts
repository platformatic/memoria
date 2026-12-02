import assert from 'node:assert/strict'
import { test } from 'node:test'
import { deserialize, serialize } from 'node:v8'
import { createCache, MemoryProvider, Protocol, type ProviderOperation } from '@platformatic/memoria'
import { createValkeyProvider } from '../src/index.ts'
import { mockDriver, storedEntry } from './driver.ts'

test('an invalidation queued after a backend read prevents its pending local fill', async t => {
  const driver = mockDriver(t)
  const key = 'cache:v2:entry::{a}'
  driver.entries.set(key, storedEntry('a', 1))
  let first = true
  const provider = await createValkeyProvider({
    prefix: 'cache',
    serializer: {
      serialize,
      deserialize: bytes => {
        if (first) {
          first = false
          // Arrive after the read's sequence check, but before its queued local fill.
          queueMicrotask(() =>
            queueMicrotask(() => {
              driver.subscribers[0].emit('messageBuffer', Buffer.from('__redis__:invalidate'), [Buffer.from(key)])
            }))
        }
        return deserialize(bytes)
      }
    }
  })
  const cache = createCache({ provider, closeProvider: true })
  t.after(() => cache.close())
  assert.equal((await cache.get('a'))?.value, 1)
  driver.entries.set(key, storedEntry('a', 2))
  assert.equal((await cache.get('a'))?.value, 2)
})

test('entries expiring during deserialization are not retained locally', async t => {
  const driver = mockDriver(t)
  t.mock.timers.enable({ apis: ['Date'], now: 1000 })
  const key = 'cache:v2:entry::{a}'
  driver.entries.set(key, { ...storedEntry('a', 1), expiresAt: 1001 })
  const provider = await createValkeyProvider({
    prefix: 'cache',
    serializer: {
      serialize,
      deserialize: bytes => {
        t.mock.timers.tick(2)
        return deserialize(bytes)
      }
    }
  })
  const cache = createCache({ provider, closeProvider: true })
  t.after(() => cache.close())
  assert.equal(await cache.get('a'), undefined)
})

test('a clock advance between local and outer deadline checks discards the old copy', async t => {
  const driver = mockDriver(t)
  t.mock.timers.enable({ apis: ['Date'], now: 1000 })
  const key = 'cache:v2:entry::{a}'
  driver.entries.set(key, { ...storedEntry('a', 1), expiresAt: 1010 })
  const provider = await createValkeyProvider({ prefix: 'cache', tracking: 'pubsub' })
  const cache = createCache({ provider, closeProvider: true })
  t.after(() => cache.close())
  assert.equal((await cache.get('a'))?.value, 1)
  driver.entries.set(key, storedEntry('a', 2))
  let calls = 0
  t.mock.method(Date, 'now', () => (++calls === 1 ? 1000 : 2000))
  assert.equal((await cache.get('a'))?.value, 2)
})

test('local-provider failures other than capacity errors reject the read with their cause', async t => {
  const driver = mockDriver(t)
  driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 1))
  const provider = await createValkeyProvider({ prefix: 'cache' })
  const cache = createCache({ provider, closeProvider: true })
  t.after(() => cache.close())
  const dispatch = MemoryProvider.prototype.dispatch
  const cause = new Error('local provider failed')
  t.mock.method(MemoryProvider.prototype, 'dispatch', async function (
    this: MemoryProvider,
    operation: ProviderOperation,
    source: string
  ) {
    if (operation.type === Protocol.SET) throw cause
    return dispatch.call(this, operation, source)
  })
  await assert.rejects(cache.get('a'), { code: 'MEMORIA_STORAGE_ERROR', cause })
})
