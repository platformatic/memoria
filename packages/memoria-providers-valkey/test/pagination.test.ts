import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { after, before, describe, test, type TestContext } from 'node:test'
import { Redis } from 'iovalkey'
import { createCache, Protocol, type CacheAPI, type ProviderAPI } from '@platformatic/memoria'
import { createValkeyProvider } from '../src/index.ts'

interface Fixture {
  cache: CacheAPI<number>
  provider: ProviderAPI<number>
  prefix: string
  index: string
}

describe('index pagination and orphan cleanup', { timeout: 20000 }, () => {
  const url = new URL(process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379')
  const connection = { host: url.hostname, port: Number(url.port || 6379) }
  const admin = new Redis({ ...connection, lazyConnect: true, retryStrategy: () => null })
  before(() => admin.connect())
  after(() => admin.disconnect())

  async function fixture (t: TestContext): Promise<Fixture> {
    const prefix = `pagination:${randomUUID()}`
    const provider = await createValkeyProvider<number>({ prefix, connection, tracking: 'pubsub' })
    const cache = createCache({ provider, closeProvider: true })
    t.after(async () => {
      await cache.close()
      const keys = await admin.keys(`${prefix}:v2:*`)
      if (keys.length) {
        await admin.del(...keys)
      }
    })
    return { cache, provider, prefix, index: `${prefix}:v2:entries` }
  }

  test('orphans before and after the offset do not consume page slots or decode skipped values', async t => {
    const { cache, provider, prefix, index } = await fixture(t)
    for (const position of [20, 90, 95, 130]) {
      await cache.set(`item:${position}`, position)
    }
    for (let position = 0; position < 140; position++) {
      await admin.hset(index, `item:${position}`, position)
    }
    const reads = t.mock.method(Redis.prototype, 'hmgetBuffer')
    const page = await provider.dispatch(
      {
        type: Protocol.LIST,
        options: { offset: 1, limit: 2, withValues: true }
      },
      'client'
    )
    assert.deepEqual(
      page.map(entry => entry.value),
      [90, 95]
    )
    assert.ok(!reads.mock.calls.some(call => call.arguments[0] === `${prefix}:v2:entry::{item:20}`))
    for (const position of [0, 19, 21, 89, 91, 94]) {
      assert.equal(await admin.hexists(index, `item:${position}`), 0)
    }
    // Pagination stops when full; references beyond the page have not been inspected.
    assert.equal(await admin.hexists(index, 'item:96'), 1)
  })

  test('entire orphan batches are skipped while parallel existence checks stay bounded at 64', async t => {
    const { cache, index } = await fixture(t)
    for (let position = 130; position < 135; position++) {
      await cache.set(`item:${position}`, position)
    }
    for (let position = 0; position < 140; position++) {
      await admin.hset(index, `item:${position}`, position)
    }
    let active = 0
    let maximum = 0
    const original = Redis.prototype.exists
    t.mock.method(Redis.prototype, 'exists', async function (this: Redis, ...args: Parameters<Redis['exists']>) {
      maximum = Math.max(maximum, ++active)
      try {
        return await original.apply(this, args)
      } finally {
        active--
      }
    })
    assert.deepEqual(
      await cache.list(),
      [130, 131, 132, 133, 134].map(value => `item:${value}`)
    )
    assert.equal(maximum, 64)
    assert.equal(await admin.hlen(index), 5)
  })

  test('orphan deletions are grouped by index and indexes unrelated to the orphan are left alone', async t => {
    const { cache, prefix } = await fixture(t)
    await cache.set('a', 1, { tags: ['a'] })
    await cache.set('b', 2, { tags: ['b'] })
    await cache.set('c', 3, { tags: ['c'] })
    for (const tag of ['a', 'b']) {
      await admin.hset(`${prefix}:v2:tag::${tag}`, 'orphan:1', 0, 'orphan:2', 0)
    }
    const removals = t.mock.method(Redis.prototype, 'hdel')
    const indexes = t.mock.method(Redis.prototype, 'hgetall')
    assert.deepEqual(await cache.listByTags([['a', 'b'], 'a', 'b', 'c']), ['a', 'b', 'c'])
    assert.equal(indexes.mock.callCount(), 3)
    assert.deepEqual(
      removals.mock.calls.map(call => call.arguments),
      [
        [`${prefix}:v2:tag::a`, 'orphan:1', 'orphan:2'],
        [`${prefix}:v2:tag::b`, 'orphan:1', 'orphan:2']
      ]
    )
  })

  test('zero-length pages do not read candidates or remove index references', async t => {
    const { provider, index } = await fixture(t)
    await admin.hset(index, 'orphan', 0)
    const reads = t.mock.method(Redis.prototype, 'exists')
    const removals = t.mock.method(Redis.prototype, 'hdel')
    assert.deepEqual(
      await provider.dispatch(
        {
          type: Protocol.LIST,
          options: { offset: 0, limit: 0 }
        },
        'client'
      ),
      []
    )
    assert.equal(reads.mock.callCount(), 0)
    assert.equal(removals.mock.callCount(), 0)
    assert.equal(await admin.hexists(index, 'orphan'), 1)
  })

  test('a failed batch read does not start orphan cleanup', async t => {
    const { cache, prefix, index } = await fixture(t)
    await cache.set('broken', 1)
    await admin.set(`${prefix}:v2:entry::{broken}`, 'not a hash', 'EX', 60)
    await admin.hset(index, 'orphan', 0)
    const removals = t.mock.method(Redis.prototype, 'hdel')
    await assert.rejects(cache.list({ withValues: true }), { code: 'MEMORIA_STORAGE_ERROR' })
    assert.equal(removals.mock.callCount(), 0)
    assert.equal(await admin.hexists(index, 'orphan'), 1)
  })

  test('a cleanup error rejects the listing and retains its original cause', async t => {
    const { cache, index } = await fixture(t)
    await admin.hset(index, 'orphan:1', 0, 'orphan:2', 0)
    const cause = new Error('orphan cleanup failed')
    t.mock.method(Redis.prototype, 'hdel', async (): Promise<never> => {
      throw cause
    })
    await assert.rejects(cache.list(), { code: 'MEMORIA_STORAGE_ERROR', cause })
  })
})
