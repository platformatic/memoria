import { Cluster, Redis } from 'iovalkey'
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test, type TestContext, after, before, describe } from 'node:test'
import { type Cache, Protocol, createWorkerCache, createWorkerServer } from '@platformatic/memoria'
import {
  createValkeyCache,
  ValkeyCache,
  type ValkeyCacheOptions
} from '../../src/index.ts'
import { setTimeout } from 'node:timers/promises'

for (const cluster of [false, true]) {
  test(`namespace indexes follow root and view writes (cluster: ${cluster})`, async () => {
    const url = new URL(
      cluster
        ? (process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001')
        : (process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379')
    )
    const connection = { host: url.hostname, port: Number(url.port) }
    const options = {
      prefix: `views:${randomUUID()}`,
      ...(cluster ? { nodes: [connection] } : { connection })
    }
    await using writer = await createValkeyCache({
      ...options,
      namespace: {
        formatter: (name: string, id: string) => `${name}/${id}`,
        mapper: (key: string) => {
          const [namespace, id] = key.split('/')
          return { namespace, id }
        }
      }
    })
    await using reader = await createValkeyCache(options)
    const users = writer.namespace<number>('users')
    const view = reader.namespace<number>('users')
    assert.equal(reader.ref('users/1'), view.ref('1'))
    assert.ok(reader.belongsTo('pages/1'))
    await users.set('1', 42, { tags: ['red'] })
    await writer.set('pages/1', 'home', { tags: ['red'], parentIds: [users.ref('1')] })
    await writer.set('users/2', 43, { tags: ['blue'], parentIds: ['pages/1'] })
    assert.deepEqual(await view.list(), ['1', '2'])
    assert.deepEqual(await view.listByTags(['red']), ['1'])
    const first = await view.get('1')
    assert.deepEqual(first?.tags, ['red'])
    assert.ok(first && !('internalTag' in first))
    const children = await view.children('1', { recursive: true, withValues: true })
    assert.deepEqual(children.map(item => item.id), ['2'])
    assert.deepEqual(children[0].tags, ['blue'])
    const all = await reader.list({ withValues: true })
    assert.ok(all.every(item => item.tags.length === 1 && !('internalTag' in item)))
    await writer.set('pages/keep', 'keep', { tags: ['red'] })
    await users.deleteByTags(['red'])
    assert.deepEqual(await view.list(), [])
    assert.deepEqual(await reader.list(), ['pages/keep'])

    await writer.set('pages/other', 'other', { tags: ['blue', 'green'] })
    await writer.deleteByTags([[]])
    const remaining = await reader.list()
    assert.equal(remaining.length, 2)
    await writer.deleteByTags(['red', ['blue', 'green']])
    assert.deepEqual(await reader.list(), [])
  })

  test(`discovery counts shared prefixes and prunes empty indexes (cluster: ${cluster})`, async () => {
    const url = new URL(
      cluster
        ? (process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001')
        : (process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379')
    )
    const connection = { host: url.hostname, port: Number(url.port) }
    const config = cluster ? { nodes: [connection] } : { connection }
    const prefix = `discovery:${randomUUID()}`
    const options = { ...config, prefix }
    await using first = await createValkeyCache(options)
    await using second = await createValkeyCache(options)
    await Promise.all([first.set('a', 1), second.set('b', 2)])
    await first.set('a', 3)
    await first.close()
    const active = await second.listCaches()
    assert.deepEqual(active.filter(cache => cache.prefix === prefix), [{ prefix, size: 2 }])

    await second.delete('a')
    await second.updateValidity('b', 0)
    const empty = await second.listCaches()
    assert.ok(!empty.some(cache => cache.prefix === prefix))
    const removed = await second.pruneEmptyCaches()
    assert.ok(removed.includes(prefix))
    await second.set('c', 4)
    const restored = await second.listCaches()
    assert.deepEqual(restored.find(cache => cache.prefix === prefix), { prefix, size: 1 })
    await second.delete('c')
  })

  test(`metadata updates invalidate peer copies without invalidating children (cluster: ${cluster})`, async () => {
    const url = new URL(
      cluster
        ? (process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001')
        : (process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379')
    )
    const connection = { host: url.hostname, port: Number(url.port) }
    const options = {
      prefix: `metadata:${randomUUID()}`,
      tracking: 'pubsub' as const,
      ...(cluster ? { nodes: [connection] } : { connection })
    }
    await using writer = await createValkeyCache<number>(options)
    await using reader = await createValkeyCache<number>(options)
    await writer.updateMetadata('missing', 'ignored')
    assert.equal(await writer.getMetadata('missing'), undefined)
    await writer.set('parent', 1, { metadata: 'old', ttl: 30000 })
    await writer.set('child', 2, { parentIds: ['parent'] })
    const before = await reader.get('parent')
    assert.equal(before?.metadata, 'old')
    await writer.updateMetadata('parent', 'new')
    assert.equal(await reader.getMetadata('parent'), 'new')
    const expected = { ...before, metadata: 'new' }
    assert.deepEqual(await writer.get('parent'), expected)

    // Classic invalidations can arrive after the publisher has returned.
    for (let attempt = 0; attempt < 100; attempt++) {
      const current = await reader.get('parent')
      if (current?.metadata === 'new') {
        break
      }
      await setTimeout(10)
    }
    assert.deepEqual(await reader.get('parent'), expected)
    await writer.updateMetadata('parent', undefined)
    assert.equal(await reader.getMetadata('parent'), undefined)
    await writer.updateMetadata('child', false)
    assert.equal(await reader.getMetadata('child'), false)
    assert.deepEqual(await writer.children('parent'), ['child'])
    await writer.delete('parent')
  })

  test(`metadata updates do not recreate entries that expire before the write (cluster: ${cluster})`, async t => {
    const url = new URL(
      cluster
        ? (process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001')
        : (process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379')
    )
    const connection = { host: url.hostname, port: Number(url.port) }
    const prefix = `metadata-expiration:${randomUUID()}`
    const key = `${prefix}:v2:entry::{a}`
    const admin = cluster ? new Cluster([connection]) : new Redis(connection)
    t.after(() => admin.disconnect())
    await using cache = await createValkeyCache({
      prefix,
      ...(cluster ? { nodes: [connection] } : { connection })
    })
    await cache.set('a', 1, { metadata: 'old' })
    assert.equal(await admin.exists(key), 1)

    // Expire the stored entry immediately before Valkey receives the metadata update.
    const original = Redis.prototype.sendCommand
    let expired = false
    t.mock.method(Redis.prototype, 'sendCommand', async function (this: Redis, ...args: Parameters<Redis['sendCommand']>) {
      const [command] = args
      if (command.name === 'hsetex' && command.args[0] === key) {
        assert.equal(await admin.pexpire(key, 0), 1)
        expired = true
      }
      return original.apply(this, args)
    })

    await cache.updateMetadata('a', 'new')
    assert.ok(expired)
    assert.equal(await admin.exists(key), 0)
    assert.equal(await cache.getMetadata('a'), undefined)
    assert.equal(await cache.get('a'), undefined)
  })

  test(`a lost command socket restores reads and writes (cluster: ${cluster})`, { timeout: 15000 }, async t => {
    const url = new URL(
      cluster
        ? (process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001')
        : (process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379')
    )
    const connection = { host: url.hostname, port: Number(url.port) }
    const calls = t.mock.method(Redis.prototype, 'call')
    await using cache = await createValkeyCache<number>({
      prefix: `reconnect:${randomUUID()}`,
      ...(cluster ? { nodes: [connection] } : { connection }),
      reconnectInterval: 10,
      reconnectAttempts: 3
    })
    // The capability probe runs on the actual command socket, not on the subscriber.
    const probe = calls.mock.calls.find(call => call.arguments[0] === 'COMMAND')
    assert.ok(probe?.this instanceof Redis)
    calls.mock.restore()
    const restored = Promise.withResolvers<void>()
    const disconnected = t.mock.fn()
    cache.onDisconnect(disconnected)
    cache.onReconnect(restored.resolve)
    await cache.set('key', 1, { ttl: 30000 })
    probe.this.disconnect()
    await restored.promise
    assert.equal(disconnected.mock.callCount(), 1)
    const entry = await cache.get('key')
    assert.equal(entry?.value, 1)
    await cache.delete('key')
    assert.equal(await cache.get('key'), undefined)
  })
}

describe('cluster', () => {
  interface ClusterPair {
    writer: Cache<number>
    reader: Cache<number>
    store: Cache<number>
    client: Cluster
    prefix: string
  }

  async function clusterPair (t: TestContext, tracking: 'native' | 'pubsub' = 'native'): Promise<ClusterPair> {
    const url = new URL(process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001')
    const nodes = [{ host: url.hostname, port: Number(url.port) }]
    const options = {
      prefix: `cluster-test:${randomUUID()}`,
      nodes,
      tracking,
      cluster: { redisOptions: { connectionName: 'memoria-cluster-test' } }
    }
    const client = new Cluster(nodes, { lazyConnect: true })
    await client.connect()
    const store = await createValkeyCache<number>(options)
    const other = await createValkeyCache<number>(options)
    const writer = store
    const reader = other
    t.after(async () => {
      try {
        await writer.close()
        await reader.close()
        for (const node of client.nodes('master')) {
          const keys = await node.keys(`${options.prefix}:v2:*`)
          await Promise.all(keys.map(key => node.del(key)))
        }
      } finally {
        client.disconnect()
      }
    })
    return { writer, reader, store, client, prefix: options.prefix }
  }

  test('closing a cluster cache drains an accepted write through publication', { timeout: 15000 }, async t => {
    const { writer, reader, store } = await clusterPair(t)
    const stored = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const original = Cluster.prototype.publish
    t.mock.method(
      Cluster.prototype,
      'publish',
      async function (this: Cluster, ...args: Parameters<Cluster['publish']>) {
        const result = await original.apply(this, args)
        stored.resolve()
        await release.promise
        return result
      },
      { times: 1 }
    )
    const pending = writer.set('during-close', 1)
    await stored.promise
    const closing = store.close()
    try {
      await assert.rejects(writer.get('other'), { code: 'MEMORIA_CLOSED' })
    } finally {
      release.resolve()
    }
    await Promise.all([pending, closing])
    const entry = await reader.get('during-close')
    assert.equal(entry?.value, 1)
  })

  test('a superseded cluster write cannot replace a newer internal copy', { timeout: 15000 }, async t => {
    const { writer } = await clusterPair(t, 'pubsub')
    await writer.set('key', 0)
    const stored = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const original = Cluster.prototype.pipeline
    t.mock.method(
      Cluster.prototype,
      'pipeline',
      function (this: Cluster) {
        const pipeline = original.call(this)
        const exec = pipeline.exec.bind(pipeline)
        t.mock.method(pipeline, 'exec', async () => {
          const result = await exec()
          stored.resolve()
          await release.promise
          return result
        })
        return pipeline
      },
      { times: 1 }
    )
    const older = writer.set('key', 1)
    await stored.promise
    try {
      await writer.set('key', 2)
      const current = await writer.get('key')
      assert.equal(current?.value, 2)
    } finally {
      release.resolve()
      await older
    }
    const retained = await writer.get('key')
    assert.equal(retained?.value, 2)
  })

  test('cluster pagination reads values across independent key slots', { timeout: 15000 }, async t => {
    const { writer, reader } = await clusterPair(t)
    await writer.set('root', 0, { ttl: 60000 })
    for (let i = 0; i < 12; i++) {
      await writer.set(String(i), i, { parentIds: ['root'], tags: ['values', `tag:${i}`] })
    }
    const page = await Array.fromAsync(
      reader.listByTagsIterator(['values'], {
        batchSize: 3,
        offset: 2,
        withValues: true
      })
    )
    assert.equal(page.length, 10)
    assert.equal(new Set(page.map(entry => entry.value)).size, 10)
    await writer.updateValidity('root', Date.now() + 30000)
    await writer.delete('root')
    assert.deepEqual(await reader.list(), [])
  })

  test('cluster orphan cleanup routes each grouped HDEL to its own index key', { timeout: 15000 }, async t => {
    const { writer, reader, client, prefix } = await clusterPair(t)
    await writer.set('live', 42, { tags: ['first', 'second'] })
    for (const tag of ['first', 'second']) {
      await client.hset(`${prefix}:v2:tag::${tag}`, 'orphan:1', 0, 'orphan:2', 0)
    }
    assert.deepEqual(await reader.listByTags([['first', 'second']]), ['live'])
    for (const tag of ['first', 'second']) {
      assert.equal(await client.hexists(`${prefix}:v2:tag::${tag}`, 'orphan:1'), 0)
      assert.equal(await client.hexists(`${prefix}:v2:tag::${tag}`, 'orphan:2'), 0)
    }
  })
})

describe('pagination', () => {
  interface Fixture {
    cache: Cache<number>
    store: Cache<number>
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
      const store = await createValkeyCache<number>({ prefix, connection, tracking: 'pubsub' })
      const cache = store
      t.after(async () => {
        await cache.close()
        const keys = await admin.keys(`${prefix}:v2:*`)
        if (keys.length) {
          await admin.del(...keys)
        }
      })
      return { cache, store, prefix, index: `${prefix}:v2:entries` }
    }

    test('orphans before and after the offset do not consume page slots or decode skipped values', async t => {
      const { cache, store, prefix, index } = await fixture(t)
      for (const position of [20, 90, 95, 130]) {
        await cache.set(`item:${position}`, position)
      }
      for (let position = 0; position < 140; position++) {
        await admin.hset(index, `item:${position}`, position)
      }
      const reads = t.mock.method(Redis.prototype, 'hmgetBuffer')
      const page = await store.list({ offset: 1, limit: 2, withValues: true })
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
      const { cache: store, index } = await fixture(t)
      await admin.hset(index, 'orphan', 0)
      const reads = t.mock.method(Redis.prototype, 'exists')
      const removals = t.mock.method(Redis.prototype, 'hdel')
      assert.deepEqual(await store.list({ offset: 0, limit: 0 }), [])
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
})

describe('cache', () => {
  interface Peers {
    a: Cache
    b: Cache
    store: Cache
    prefix: string
    index: string
  }

  for (const options of [
    { prefix: '' },
    { prefix: 'bad{' },
    { prefix: 'bad}' },
    { prefix: 'bad::prefix' },
    { prefix: '\udfff' },
    { prefix: 'test', ttl: -1 },
    { prefix: 'test', tracking: 'invalid' },
    { prefix: 'test', nodes: [] },
    { prefix: 'test', cluster: {} },
    { prefix: 'test', connection: { keyPrefix: 'x' } },
    { prefix: 'test', nodes: ['localhost'], cluster: { redisOptions: { keyPrefix: 'x' } } }
  ]) {
    test(`invalid cache options reject: ${JSON.stringify(options)}`, () => {
      assert.throws(() => new ValkeyCache(options as ValkeyCacheOptions), { code: 'MEMORIA_INVALID_OPTIONS' })
    })
  }

  describe('standalone Valkey integration through public APIs', { timeout: 20000 }, () => {
    const url = new URL(process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379')
    const connection = { host: url.hostname, port: Number(url.port || 6379) }
    const admin = new Redis({ ...connection, lazyConnect: true, retryStrategy: () => null })
    before(() => admin.connect())
    after(() => admin.disconnect())

    async function peers (t: TestContext, overrides: Partial<ValkeyCacheOptions> = {}): Promise<Peers> {
      const prefix = `memoria-test:${randomUUID()}`
      const options: ValkeyCacheOptions = { prefix, connection, tracking: 'pubsub', ...overrides }
      const writer = await createValkeyCache(options)
      const store = await createValkeyCache({
        ...options,
        connection: { ...connection, connectionName: `reader:${prefix}` }
      })
      const a = writer
      const b = store
      t.after(async () => {
        await a.close()
        await b.close()
        const keys = await admin.keys(`${prefix}:v2:*`)
        if (keys.length) {
          await admin.del(...keys)
        }
      })
      return { a, b, store, prefix, index: `${prefix}:v2:entries` }
    }

    function peerMessage (t: TestContext, prefix: string, id: string): Promise<void> {
      const received = Promise.withResolvers<void>()
      const emit = Redis.prototype.emit
      // Observe the driver's public boundary after the target cache processes its invalidation.
      t.mock.method(Redis.prototype, 'emit', function (
        this: Redis,
        event: string | symbol,
        ...args: unknown[]
      ): boolean {
        const result = emit.call(this, event, ...args)
        if (
          this.options.connectionName === `reader:${prefix}` &&
          event === 'messageBuffer' &&
          Buffer.isBuffer(args[0]) &&
          args[0].toString() === `${prefix}:v2:events` &&
          Buffer.isBuffer(args[1]) &&
          JSON.parse(args[1].toString()).event.id === id
        ) {
          received.resolve()
        }
        return result
      })
      return received.promise
    }

    test('factories return ready caches and preserve values across instances', async t => {
      const { a, b, store } = await peers(t)
      assert.equal(store.status, 'ready')
      const value = {
        plain: { name: 'Ada' },
        map: new Map([['key', 123]]),
        bytes: Buffer.from('hello'),
        date: new Date(1000)
      }
      const metadata = { plain: { version: 1 }, map: new Map([['key', 'value']]) }
      await a.set('ready', value, { metadata })
      const ready = await b.get('ready')
      assert.deepEqual(ready?.value, value)
      assert.deepEqual(ready?.metadata, metadata)
      assert.deepEqual(await b.getMetadata('ready'), metadata)
      await a.delete('ready')
      assert.equal(await b.get('missing'), undefined)
      await a.delete('missing')
      await a.updateValidity('missing', null)
    })

    test('the default codec omits undefined properties and does not preserve unsupported instances', async t => {
      const { a, b } = await peers(t)
      const value = {
        plain: { present: null, absent: undefined },
        set: new Set([1, 2]),
        regexp: /hello/i,
        error: new Error('test')
      }
      await a.set('codec', value, { metadata: value })

      const expected = { plain: { present: null }, set: {}, regexp: {}, error: {} }
      const entry = await b.get('codec')
      assert.deepEqual(entry?.value, expected)
      assert.deepEqual(entry?.metadata, expected)
      assert.deepEqual(await b.getMetadata('codec'), expected)
    })

    test('schemas validate writes, remote reads, listings, and iterators', async t => {
      const schema = {
        '~standard': {
          version: 1 as const,
          vendor: 'test',
          validate (value: unknown) {
            return typeof value === 'number' && value >= 0
              ? { value }
              : { issues: [{ message: 'A non-negative number is required.' }] }
          }
        }
      }
      const { a, b, prefix } = await peers(t, { schema })
      await a.set('parent', 1)
      await a.set('child', 2, { parentIds: ['parent'], tags: ['users'] })
      await assert.rejects(a.set('parent', -1), { code: 'MEMORIA_VALIDATION_FAILED' })
      const preserved = await a.get('child')
      assert.equal(preserved?.value, 2)

      // Simulate data written by a client that does not enforce this schema.
      const { default: msgpack5 } = await import('msgpack5')
      const codec = msgpack5({ mapExtension: 0x4d })
      await admin.hset(`${prefix}:v2:entry::{child}`, 'value', codec.encode(-1))
      await assert.rejects(b.get('child'), { code: 'MEMORIA_VALIDATION_FAILED' })
      await assert.rejects(b.list({ withValues: true }), { code: 'MEMORIA_VALIDATION_FAILED' })
      await assert.rejects(b.listByTags(['users'], { withValues: true }), { code: 'MEMORIA_VALIDATION_FAILED' })
      await assert.rejects(b.children('parent', { withValues: true }), { code: 'MEMORIA_VALIDATION_FAILED' })
      await assert.rejects(Array.fromAsync(b.listIterator({ withValues: true, batchSize: 1 })), {
        code: 'MEMORIA_VALIDATION_FAILED'
      })
      await assert.rejects(Array.fromAsync(b.listByTagsIterator(['users'], { withValues: true })), {
        code: 'MEMORIA_VALIDATION_FAILED'
      })
      await assert.rejects(Array.fromAsync(b.childrenIterator('parent', { withValues: true })), {
        code: 'MEMORIA_VALIDATION_FAILED'
      })
      assert.deepEqual(await b.listByTags(['users']), ['child'])
      await b.delete('child')
    })

    test('invalid names and pagination reject before changing entries', async t => {
      const { a, store } = await peers(t)
      await a.set('parent', 1)
      await a.set('child', 2, { parentIds: ['parent'] })
      for (const id of ['', 'bad{', 'bad::id', '\ud800']) {
        await assert.rejects(a.get(id), { code: 'MEMORIA_INVALID_OPTIONS' })
        await assert.rejects(a.set('parent', 3, { parentIds: [id] }), { code: 'MEMORIA_INVALID_OPTIONS' })
        await assert.rejects(a.children(id), { code: 'MEMORIA_INVALID_OPTIONS' })
      }
      await assert.rejects(a.set('parent', 3, { tags: ['bad::tag'] }), { code: 'MEMORIA_INVALID_OPTIONS' })
      await assert.rejects(a.listByTags([['bad{']]), { code: 'MEMORIA_INVALID_OPTIONS' })
      await assert.rejects(a.set('parent', 3, { ttl: -1 }), { code: 'MEMORIA_INVALID_OPTIONS' })
      await assert.rejects(a.updateValidity('parent', 0.5), { code: 'MEMORIA_INVALID_OPTIONS' })
      await assert.rejects(store.list({ offset: -1, limit: 1 }), {
        code: 'MEMORIA_INVALID_OPTIONS'
      })
      const child = await a.get('child')
      assert.equal(child?.value, 2)
    })

    test('literal names are stored in entry, parent, tag and global keys', async t => {
      const { a, prefix, index } = await peers(t)
      const id = 'user:🍐'
      await a.set(id, 1, { parentIds: ['group:1'], tags: ['tag:1'] })
      assert.equal(await admin.hget(`${prefix}:v2:entry::{${id}}`, 'id'), id)
      for (const key of [index, `${prefix}:v2:entry:children::{group:1}`, `${prefix}:v2:tag::tag:1`]) {
        assert.deepEqual(await admin.hkeys(key), [id])
      }
      await a.delete('group:1')
      assert.equal(await admin.exists(`${prefix}:v2:entry::{${id}}`), 0)
    })

    test('timestamp ties are ordered by identifier before pagination', async t => {
      const { a, b, prefix, index } = await peers(t)
      for (const id of ['c', 'a', 'b']) {
        await a.set(id, id)
        await admin.hset(`${prefix}:v2:entry::{${id}}`, 'updatedAt', 1)
        await admin.hset(index, id, 1)
      }
      assert.deepEqual(await Array.fromAsync(b.listIterator({ offset: 1, batchSize: 2 })), ['b', 'c'])
      const entries = await b.list({ withValues: true })
      assert.deepEqual(
        entries.map(entry => entry.value),
        ['a', 'b', 'c']
      )
    })

    test('remote cascades handle cycles, shared descendants and newly created parents', async t => {
      const { a, b } = await peers(t)
      await a.set('a', 1, { parentIds: ['b'] })
      await a.set('b', 2, { parentIds: ['a'], ttl: 60000 })
      await a.set('c', 3, { parentIds: ['a', 'b'], tags: ['one', 'both'] })
      const parent = await b.get('a')
      const child = await b.get('b')
      assert.equal(parent?.expiresAt, child?.expiresAt)
      assert.deepEqual(await b.children('a', { recursive: true }), ['b', 'c'])
      const children = await b.children('a', { withValues: true })
      assert.deepEqual(
        children.map(entry => entry.value),
        [2, 3]
      )
      assert.deepEqual(await b.listByTags([['one', 'both'], []]), ['c'])
      await a.delete('a')
      assert.deepEqual(await b.list(), [])
    })

    test('rewrites invalidate internal copies, descendants and old tag membership', async t => {
      const { a, b, prefix } = await peers(t)
      await a.set('tagged', 1, { tags: ['old'] })
      await a.set('child', 2, { parentIds: ['tagged'] })
      const previous = await b.get('tagged')
      const update = peerMessage(t, prefix, 'tagged')
      await a.set('tagged', 42, { tags: ['new'] })
      await update
      const updated = await b.get('tagged')
      assert.equal(updated?.value, 42)
      const retained = await b.get('tagged')
      assert.equal(retained?.createdAt, previous?.createdAt)
      assert.equal(await b.get('child'), undefined)
      assert.deepEqual(await b.listByTags(['old']), [])
      assert.deepEqual(
        await Array.fromAsync(b.listByTagsIterator(['new'], { batchSize: 1, withValues: true })).then(entries =>
          entries.map(entry => entry.value)),
        [42]
      )
    })

    test('validity changes update child entries and expiring index fields', async t => {
      const { a, b, index } = await peers(t)
      await a.set('root', 1)
      await a.set('child', 2, { parentIds: ['root'] })
      const at = Date.now() + 60000
      await a.updateValidity('root', at)
      const child = await b.get('child')
      assert.equal(child?.expiresAt, at)
      assert.deepEqual(await admin.call('HPEXPIRETIME', index, 'FIELDS', 1, 'child'), [at])
      await a.updateValidity('root', null)
      await a.updateValidity('child', null)
      assert.deepEqual(await admin.call('HPTTL', index, 'FIELDS', 1, 'child'), [-1])
      await a.updateValidity('root', 0)
      assert.equal(await b.get('root'), undefined)
    })

    test('stale and expired entries obey deadlines and listing repairs orphans', async t => {
      const { a, b, prefix, index } = await peers(t)
      await a.set('old', 1)
      await admin.hset(`${prefix}:v2:entry::{old}`, 'staleAt', 1)
      assert.equal(await b.get('old'), undefined)
      const stale = await b.get('old', { allowStale: true })
      assert.equal(stale?.value, 1)
      await a.updateValidity('old', 0)
      await setTimeout(10)
      assert.equal(await b.get('old', { allowStale: true }), undefined)
      await admin.hset(index, 'orphan', 0)
      assert.deepEqual(await b.list(), [])
      assert.equal(await admin.hexists(index, 'orphan'), 0)
    })

    test('validity updates preserve tighter descendants and never exceed a finite parent', async t => {
      const { a, b } = await peers(t)
      await a.set('parent', 1, { ttl: 120000 })
      await a.set('child', 2, { parentIds: ['parent'], ttl: 30000 })
      const before = await a.get('child')
      assert.ok(before)
      await a.updateValidity('parent', Date.now() + 60000)
      const limited = await a.get('child')
      assert.equal(limited?.expiresAt, before.expiresAt)
      await a.updateValidity('child', null)
      const parent = await a.get('parent')
      const extended = await a.get('child')
      assert.ok(parent)
      assert.equal(extended?.expiresAt, parent.expiresAt)
      await a.updateValidity('child', null)
      const retained = await a.get('child')
      assert.equal(retained?.expiresAt, parent.expiresAt)
      const children = await b.children('parent', { expired: true, withValues: true })
      assert.deepEqual(
        children.map(entry => entry.id),
        ['child']
      )
    })

    test('a full internal cache does not reject backend writes', async t => {
      const { a, b } = await peers(t, { maxEntries: 0 })
      await a.set('a', 1)
      await a.set('b', 2)
      const first = await b.get('a')
      const second = await b.get('b')
      assert.equal(first?.value, 1)
      assert.equal(second?.value, 2)
    })

    test('serialization failures are coded and metadata-only access bypasses decoding', async t => {
      const { a, b, prefix } = await peers(t)
      await assert.rejects(a.set('unsupported', Symbol('unsupported')), { code: 'MEMORIA_SERIALIZATION_FAILED' })
      await a.set('corrupt', 1)
      await admin.hset(`${prefix}:v2:entry::{corrupt}`, 'value', Buffer.from([0xdb]))
      assert.deepEqual(await b.list(), ['corrupt'])
      await assert.rejects(b.get('corrupt'), { code: 'MEMORIA_SERIALIZATION_FAILED' })
      await b.delete('corrupt')
    })

    test('backend errors in listings, traversal, validity and publication retain their causes', async t => {
      const { a, b, prefix, index } = await peers(t)
      await a.set('a', 1)
      const key = `${prefix}:v2:entry::{a}`
      await admin.set(key, 'not a hash', 'EX', 60)
      for (const operation of [
        () => b.get('a'),
        () => a.delete('a'),
        () => a.updateValidity('a', Date.now() + 60000)
      ]) {
        await assert.rejects(operation(), { code: 'MEMORIA_STORAGE_ERROR' })
      }
      await admin.set(index, 'not a hash', 'EX', 60)
      await assert.rejects(b.list(), { code: 'MEMORIA_STORAGE_ERROR' })
      await admin.set(`${prefix}:v2:tag::tag`, 'not a hash', 'EX', 60)
      await assert.rejects(b.listByTags(['tag']), { code: 'MEMORIA_STORAGE_ERROR' })
      await admin.set(`${prefix}:v2:entry:children::{virtual}`, 'not a hash', 'EX', 60)
      await assert.rejects(b.delete('virtual'), { code: 'MEMORIA_STORAGE_ERROR' })
      await admin.hset(`${prefix}:v2:entry:children::{parent}`, 'a', 1)
      await assert.rejects(b.children('parent', { withValues: true }), { code: 'MEMORIA_STORAGE_ERROR' })
      await admin.del(index)
      const cause = new Error('publication failed')
      t.mock.method(Redis.prototype, 'publish', async (): Promise<never> => {
        throw cause
      })
      await assert.rejects(a.set('publication', 2), { code: 'MEMORIA_STORAGE_ERROR', cause })
    })

    test('a registry failure reports the cause after storing the entry', async t => {
      const { a, b } = await peers(t)
      const cause = new Error('Registration failed.')
      t.mock.method(Redis.prototype, 'sadd', async (): Promise<never> => {
        throw cause
      })
      await assert.rejects(a.set('key', 1), { code: 'MEMORIA_STORAGE_ERROR', cause })
      const stored = await b.get('key')
      assert.equal(stored?.value, 1)
    })

    test('individual pipeline reply errors propagate after exec resolves', async t => {
      const { a } = await peers(t)
      const original = Redis.prototype.pipeline
      const cause = new Error('pipeline command failed')
      t.mock.method(Redis.prototype, 'pipeline', function (this: Redis) {
        const pipeline = original.call(this)
        t.mock.method(pipeline, 'exec', async () => [[cause, null]])
        return pipeline
      })
      await assert.rejects(a.set('pipeline', 1, { ttl: 60000 }), { code: 'MEMORIA_STORAGE_ERROR', cause })
    })

    test('custom serializers are used for values but not ID-only listings', async t => {
      let decoded = 0
      const { a, b } = await peers(t, {
        serializer: value => Buffer.from(String(value)),
        deserializer: bytes => {
          decoded++
          return bytes.toString()
        }
      })
      await a.set('a', 'payload')
      assert.deepEqual(await b.list(), ['a'])
      assert.equal(decoded, 0)
      const entry = await b.get('a')
      assert.equal(entry?.value, 'payload')
      assert.equal(decoded, 1)
    })

    test('native tracking invalidates internal copies after external deletion', async t => {
      const { a, prefix } = await peers(t, { tracking: 'native' })
      await a.set('a', 1)
      const initial = await a.get('a')
      assert.equal(initial?.value, 1)
      await admin.del(`${prefix}:v2:entry::{a}`)
      for (let i = 0; i < 100; i++) {
        const entry = await a.get('a')
        if (!entry) {
          break
        }
        await setTimeout(5)
      }
      assert.equal(await a.get('a'), undefined)
    })

    test('a pending backend read cannot refill a copy invalidated by a peer update', async t => {
      const { a, b, prefix } = await peers(t)
      await a.set('key', 1)
      const captured = Promise.withResolvers<void>()
      const release = Promise.withResolvers<void>()
      const original = Redis.prototype.hmgetBuffer
      t.mock.method(
        Redis.prototype,
        'hmgetBuffer',
        async function (this: Redis, ...args: Parameters<Redis['hmgetBuffer']>) {
          const result = await original.apply(this, args)
          if (args.includes('value')) {
            captured.resolve()
            await release.promise
          }
          return result
        },
        { times: 1 }
      )
      const pending = b.get('key')
      await captured.promise
      const update = peerMessage(t, prefix, 'key')
      try {
        await a.set('key', 2)
        await update
      } finally {
        release.resolve()
      }
      await pending
      const updated = await b.get('key')
      assert.equal(updated?.value, 2)
    })

    test('worker servers explicitly own or borrow composed Valkey caches', async t => {
      const store = await createValkeyCache({ prefix: `factory:${randomUUID()}`, connection })
      t.after(() => store.close())
      const shared = await createWorkerServer({ name: 'shared', cache: store })
      await shared.close()
      assert.equal(store.status, 'ready')
      const owned = await createValkeyCache({ prefix: `factory:${randomUUID()}`, connection })
      const server = await createWorkerServer({ name: 'owned', cache: owned, closeCache: true })
      const { MessageChannel } = await import('node:worker_threads')
      const { port1, port2 } = new MessageChannel()
      process.emit('workerMessage', { type: Protocol.CONNECT, name: 'owned', port: port2 }, 0)
      const cache = await createWorkerCache({ messagePort: port1 })
      t.after(() => cache.close())
      t.after(() => server.close())
      await cache.set('ready', 1)
      const ready = await cache.get('ready')
      assert.equal(ready?.value, 1)
      await cache.delete('ready')
      await cache.close()
      await server.close()
      assert.equal(server.status, 'closed')
      assert.equal(owned.status, 'closed')
    })

    test('child iterators page complete entries and preserve recursive order', async t => {
      const { a } = await peers(t)
      await a.set('parent', 0)
      await a.set('child', 1, { parentIds: ['parent'] })
      await a.set('grandchild', 2, { parentIds: ['child'] })
      const entries = await Array.fromAsync(
        a.childrenIterator('parent', {
          recursive: true,
          withValues: true,
          batchSize: 1
        })
      )
      assert.deepEqual(
        entries.map(entry => [entry.id, entry.value]),
        [
          ['child', 1],
          ['grandchild', 2]
        ]
      )
      assert.deepEqual(await Array.fromAsync(a.childrenIterator('missing')), [])
    })
  })
})
