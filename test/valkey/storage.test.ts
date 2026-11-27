import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test, describe, before, after, type TestContext } from 'node:test'
import { setTimeout } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import { Cache } from '../../src/index.ts'
import { kEntryKey, ValkeyStorage, type ValkeyStorageOptions } from '../../src/valkey/index.ts'
import { ValkeySubscriptions } from '../../src/valkey/subscriptions.ts'

const endpoint = process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379'

test('ValkeyStorage rejects ambiguous namespaces', () => {
  for (const prefix of ['', 'bad{', 'bad}', 'bad::prefix', '\udfff']) {
    assert.throws(() => new ValkeyStorage({ prefix }), { code: 'MEMORIA_INVALID_OPTIONS' })
  }
})

for (const options of [
  { tracking: 'invalid' },
  { nodes: [] },
  { cluster: {} },
  { connection: { keyPrefix: 'x' } },
  { nodes: ['localhost'], cluster: { redisOptions: { keyPrefix: 'x' } } }
]) {
  test(`ValkeyStorage rejects ${JSON.stringify(options)}`, () => {
    assert.throws(() => new ValkeyStorage({ prefix: 'test', ...options } as ValkeyStorageOptions), {
      code: 'MEMORIA_INVALID_OPTIONS'
    })
  })
}

describe('Valkey/Redis integration', { timeout: 20000 }, () => {
  const url = new URL(endpoint)
  const connection = { host: url.hostname, port: Number(url.port || 6379) }
  const prefix = `memoria-test:${randomUUID()}`
  const admin = new Redis({ ...connection, lazyConnect: true, retryStrategy: () => null })
  after(() => admin.disconnect())
  before(() => admin.connect())

  async function openStorage (t: TestContext) {
    const storage = new ValkeyStorage({ prefix: `${prefix}:${randomUUID()}`, connection })
    await storage.initialize()
    t.after(() => storage.close())
    return storage
  }

  test('deletion and validity changes do not create missing entries', async t => {
    const storage = await openStorage(t)
    await storage.delete('missing')
    await storage.updateValidity('missing', null)
    assert.deepEqual(await storage.list({ offset: 0, limit: 1 }), [])
  })

  test('negative list offsets reject rather than shifting the page', async t => {
    const storage = await openStorage(t)
    await assert.rejects(storage.list({ offset: -1, limit: 1 }), { code: 'MEMORIA_INVALID_OPTIONS' })
  })

  test('v2 stores literal names in all four key types', async t => {
    const { a, index } = await peers(t)
    const namespace = index.slice(0, -'entries'.length)
    const id = 'user:🍐'
    await a.set(id, 1, { parentIds: ['group:1'], tags: ['tag:1'] })
    assert.equal(await admin.hget(`${namespace}entry::{${id}}`, 'id'), id)
    for (const key of [index, `${namespace}entry:children::{group:1}`, `${namespace}tag::tag:1`]) {
      assert.deepEqual(await admin.hkeys(key), [id])
    }
    await a.delete('group:1')
    assert.equal(await admin.exists(`${namespace}entry::{${id}}`), 0)
  })

  test('direct storage rejects invalid names before writing an entry or its indexes', async t => {
    const storage = await openStorage(t)
    const error = { code: 'MEMORIA_INVALID_OPTIONS' }
    const entry = {
      id: 'a',
      value: 1,
      parentIds: [],
      tags: [],
      createdAt: 1,
      updatedAt: 1,
      expiresAt: null,
      staleAt: null
    }
    await assert.rejects(storage.set({ ...entry, tags: ['bad::tag'] }), error)
    await assert.rejects(storage.set({ ...entry, parentIds: [''] }), error)
    await assert.rejects(storage.get('bad{'), error)
    await assert.rejects(storage.children('}', { offset: 0, limit: 1 }), error)
    await assert.rejects(storage.listByTags([['a::b']], { offset: 0, limit: 1 }), error)
    assert.deepEqual(await storage.list({ offset: 0, limit: 1 }), [])
  })

  test('pages break timestamp ties by identifier', async t => {
    const storage = await openStorage(t)
    for (const id of ['c', 'a', 'b']) {
      await storage.set({
        id,
        value: id,
        tags: [],
        parentIds: [],
        createdAt: 1,
        updatedAt: 1,
        staleAt: null,
        expiresAt: Date.now() + 60000
      })
    }
    assert.deepEqual(await storage.list({ offset: 1, limit: 2 }), ['b', 'c'])
  })

  test('corrupt stored bytes fail only reads that request the value', async t => {
    const storage = await openStorage(t)
    await storage.set({
      id: 'a',
      value: 1,
      parentIds: [],
      tags: [],
      createdAt: 1,
      updatedAt: 1,
      expiresAt: null,
      staleAt: null
    })
    await admin.hset(storage[kEntryKey]('a'), 'value', 'invalid v8 data')
    assert.equal((await storage.get('a'))?.id, 'a')
    await assert.rejects(storage.get('a', { withValue: true }), { code: 'MEMORIA_SERIALIZATION_FAILED' })
    await storage.delete('a')
  })

  test('individual pipeline errors propagate even if exec itself succeeds', async t => {
    const storage = await openStorage(t)
    const key = storage[kEntryKey]('wrong-type')
    await admin.set(key, 'not a hash', 'EX', 60)
    await assert.rejects(
      storage.set({
        id: 'wrong-type',
        value: 1,
        tags: [],
        parentIds: [],
        createdAt: 0,
        updatedAt: 1,
        staleAt: null,
        expiresAt: Date.now() + 60000
      }),
      error =>
        error instanceof Error &&
        'code' in error &&
        error.code === 'MEMORIA_STORAGE_ERROR' &&
        String(error.cause).includes('WRONGTYPE')
    )
    await admin.del(key)
  })

  test('an unsupported server rejects initialization before accepting writes', async t => {
    const storage = new ValkeyStorage({ prefix, connection })
    t.mock.method(Redis.prototype, 'call', async () => [null])
    await assert.rejects(storage.initialize(), { code: 'MEMORIA_STORAGE_ERROR', message: /HSETEX/ })
    assert.equal(storage.initialized, false)
  })

  test('an owned provider retries with the same Valkey storage after startup failure', async t => {
    const cache = new Cache({ storage: new ValkeyStorage({ prefix, connection }) })
    t.after(() => cache.close())
    t.mock.method(
      Redis.prototype,
      'call',
      async () => {
        throw new Error('temporary backend failure')
      },
      { times: 1 }
    )
    await assert.rejects(cache.initialize(), { code: 'MEMORIA_STORAGE_ERROR' })

    await cache.initialize()
    await cache.set('retry', 42, { ttl: 60000 })
    assert.equal((await cache.get('retry'))?.value, 42)
    await cache.delete('retry')
  })

  test('a driver ending before ready rejects initialization', async t => {
    t.mock.method(Redis.prototype, 'connect', async function (this: Redis) {
      this.emit('end')
    })
    const storage = new ValkeyStorage({ prefix, connection })
    await assert.rejects(storage.initialize(), { code: 'MEMORIA_STORAGE_ERROR', message: /ended before ready/ })
    assert.equal(storage.initialized, false)
  })

  test('changing cluster membership drops local copies only when membership changes', async t => {
    const events: unknown[] = []
    const subscriptions = new ValkeySubscriptions(`${prefix}:`, 'local', 'pubsub', event => events.push(event))
    t.after(() => subscriptions.close())
    await subscriptions.sync([admin])
    events.length = 0
    await subscriptions.sync([admin])
    assert.deepEqual(events, [])
    await subscriptions.sync([])
    assert.deepEqual(events, [{ type: 'invalidate', id: null }])
  })

  test('a malformed publication does not suppress the next valid event', async t => {
    const storage = await openStorage(t)
    const delivered = Promise.withResolvers<string>()
    storage.subscribe(event => {
      if (event.id !== null) {
        delivered.resolve(event.id)
      }
    })
    const channel = storage[kEntryKey]('a').split('entry::{')[0] + 'events'
    await admin.publish(channel, 'not json')
    await admin.publish(
      channel,
      JSON.stringify({ sender: 'other', event: { type: 'create', id: 'ok', source: 'client' } })
    )
    assert.equal(await delivered.promise, 'ok')
  })

  async function peers (t: TestContext) {
    const options = { prefix: `${prefix}:${randomUUID()}`, connection, tracking: 'pubsub' as const }
    const index = `${options.prefix}:v2:entries`
    const a = new Cache({ storage: new ValkeyStorage(options) })
    const storage = new ValkeyStorage(options)
    const b = new Cache({ storage })
    t.after(() => Promise.all([a.close(), b.close()]))
    await Promise.all([a.initialize(), b.initialize()])
    return { a, b, storage, index }
  }

  test('serializable values and arbitrary identifiers survive a round trip', async t => {
    const { a, b, storage } = await peers(t)
    const id = '特殊:🍐'
    const value = new Map([['key', 123n]])
    await a.set('root', 1)
    await a.set(id, value, { parentIds: ['root'], tags: ['all', 'tag:1'] })
    assert.deepEqual((await b.get(id))?.value, value)
    assert.equal((await storage.get(id))?.value, undefined)
    assert.deepEqual(await b.listByTags([['all', 'tag:1'], []]), [id])
    assert.deepEqual(await b.children('root', { recursive: true }), [id])
    await a.delete('root')
  })

  test('published rewrites invalidate the remote value and tag index', async t => {
    const { a, b } = await peers(t)
    const id = 'tagged'
    await a.set(id, 1, { tags: ['old:tag'] })
    await b.get(id)
    // Wait for the other provider's publication, not a fixed pub/sub delivery delay.
    const update = Promise.withResolvers<void>()
    b.subscribe(event => {
      if (event.type === 'update' && event.id === id && event.source === a.id) {
        update.resolve()
      }
    })
    await a.set(id, 42, { parentIds: ['root'], tags: ['all'] })
    await update.promise
    assert.equal((await b.get(id))?.value, 42)
    assert.deepEqual(await b.listByTags(['old:tag']), [])
    await a.delete(id)
  })

  test('parent validity updates expiry on child entries and index fields', async t => {
    const { a, storage, index } = await peers(t)
    const id = 'child'
    await a.set('root', 1)
    await a.set(id, 2, { parentIds: ['root'] })
    const at = Date.now() + 60000
    await a.updateValidity('root', at)
    assert.equal((await storage.get(id))?.expiresAt, at)
    assert.deepEqual(await admin.call('HPEXPIRETIME', index, 'FIELDS', 1, id), [at])
    await a.updateValidity('root', null)
    await a.updateValidity(id, null)
    assert.deepEqual(await admin.call('HPTTL', index, 'FIELDS', 1, id), [-1])
    // Use an absolute past deadline; the server may be running on a different clock.
    await a.updateValidity('root', 0)
    assert.equal(await storage.get('root'), undefined)
  })

  test('expired entries disappear from tag listings', async t => {
    const { a, b } = await peers(t)
    await a.set('short', 1, { tags: ['short'] })
    const [seconds, micros] = await admin.time()
    await a.updateValidity('short', Number(seconds) * 1000 + Math.floor(Number(micros) / 1000) + 30)
    await setTimeout(60)
    assert.equal(await b.get('short'), undefined)
    assert.deepEqual(await b.listByTags(['short']), [])
  })

  test('listing repairs orphan index fields', async t => {
    const { b, index } = await peers(t)
    await admin.hset(index, 'orphan', '0')
    await b.list()
    assert.equal(await admin.hexists(index, 'orphan'), 0)
  })

  test('unsupported values reject writes with a serialization error', async t => {
    const { a } = await peers(t)
    await assert.rejects(
      a.set('unsupported', () => {}),
      { code: 'MEMORIA_SERIALIZATION_FAILED' }
    )
  })

  test('metadata reads and ID-only listings bypass the custom value codec', async t => {
    let decoded = 0
    const storage = new ValkeyStorage<string>({
      prefix: `${prefix}:codec`,
      connection,
      serializer: {
        serialize: value => Buffer.from(value),
        deserialize: bytes => {
          decoded++
          return bytes.toString()
        }
      }
    })
    t.after(() => storage.close())
    await storage.initialize()
    await storage.set({
      id: 'a',
      tags: [],
      parentIds: [],
      value: 'payload',
      createdAt: 1,
      updatedAt: 2,
      staleAt: null,
      expiresAt: null
    })
    assert.equal((await storage.get('a'))?.value, undefined)
    assert.deepEqual(await storage.list({ offset: 0, limit: 1 }), ['a'])
    assert.equal(decoded, 0)
    assert.equal((await storage.get('a', { withValue: true }))?.value, 'payload')
    assert.equal(decoded, 1)
    await storage.delete('a')
  })

  test('auto falls back to pub/sub when tracking is denied, while native fails', async t => {
    const username = `${prefix}:pubsub-only`
    const password = randomUUID()
    await admin.call(
      'ACL',
      'SETUSER',
      username,
      'on',
      `>${password}`,
      `~${prefix}:*`,
      `&${prefix}:*`,
      '+info',
      '+client',
      '-client|tracking',
      '+subscribe'
    )
    t.after(() => admin.call('ACL', 'DELUSER', username))
    const options = { prefix: `${prefix}:fallback`, connection: { ...connection, username, password } }
    const storage = new ValkeyStorage(options)
    const native = new ValkeyStorage({ ...options, tracking: 'native' })
    t.after(() => Promise.all([storage.close(), native.close()]))
    await storage.initialize()
    await assert.rejects(native.initialize(), { code: 'MEMORIA_STORAGE_ERROR' })
  })

  test('subscription reconnect invalidates local copies and resumes publications', async t => {
    const options = {
      prefix: `${prefix}:reconnect`,
      connection: { ...connection, connectionName: prefix },
      tracking: 'pubsub' as const
    }
    const storage = new ValkeyStorage(options)
    const writer = new ValkeyStorage(options)
    t.after(() => Promise.all([storage.close(), writer.close()]))
    await Promise.all([storage.initialize(), writer.initialize()])
    const restored = Promise.withResolvers<void>()
    const published = Promise.withResolvers<void>()
    let invalidations = 0
    storage.subscribe(event => {
      if (event.type === 'invalidate' && event.id === null && ++invalidations === 2) {
        restored.resolve()
      }
      if (event.type === 'create' && event.id === 'after') {
        published.resolve()
      }
    })
    // Disconnect only the subscribers created by this run.
    const clients = (await admin.call('CLIENT', 'LIST', 'TYPE', 'pubsub')) as string
    const ids = clients
      .trim()
      .split('\n')
      .map(line => Object.fromEntries(line.split(' ').map(field => field.split('='))))
      .filter(client => client.name === prefix)
      .map(client => client.id)
    assert.equal(ids.length, 2)
    await Promise.all(ids.map(id => admin.call('CLIENT', 'KILL', 'ID', id)))
    await restored.promise
    await writer.publish({ type: 'create', id: 'after', source: writer.id })
    await published.promise
  })

  test('native tracking observes out-of-band deletes without publishing cache events', async t => {
    const storage = new ValkeyStorage({ prefix: `${prefix}:native`, connection, tracking: 'native' })
    const cache = new Cache({ storage })
    t.after(() => cache.close())
    await cache.initialize()
    await cache.set('a', 1)
    assert.equal((await cache.get('a'))?.value, 1)
    const events: string[] = []
    cache.subscribe(event => events.push(event.type))
    const key = `${prefix}:native:v2:entry::{a}`
    await admin.del(key)
    for (let i = 0; i < 100 && (await cache.get('a')); i++) {
      await setTimeout(5)
    }
    assert.equal(await cache.get('a'), undefined)
    assert.deepEqual(events, [])
    await storage.list({ offset: 0, limit: 1 })
  })
})
