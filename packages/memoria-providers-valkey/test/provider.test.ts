import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { describe, before, after, test, type TestContext } from 'node:test'
import { setTimeout } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import {
  createCache,
  createWorkerCache,
  Protocol,
  type CacheAPI,
  type ProviderAPI,
  type ProviderOperation
} from '@platformatic/memoria'
import { createValkeyProvider, createValkeyServer, ValkeyProvider, type ValkeyProviderOptions } from '../src/index.ts'

interface Peers {
  a: CacheAPI
  b: CacheAPI
  provider: ProviderAPI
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
  test(`invalid provider options reject: ${JSON.stringify(options)}`, () => {
    assert.throws(() => new ValkeyProvider(options as ValkeyProviderOptions), { code: 'MEMORIA_INVALID_OPTIONS' })
  })
}

describe('standalone Valkey integration through public APIs', { timeout: 20000 }, () => {
  const url = new URL(process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379')
  const connection = { host: url.hostname, port: Number(url.port || 6379) }
  const admin = new Redis({ ...connection, lazyConnect: true, retryStrategy: () => null })
  before(() => admin.connect())
  after(() => admin.disconnect())

  async function peers (t: TestContext, overrides: Partial<ValkeyProviderOptions> = {}): Promise<Peers> {
    const prefix = `memoria-test:${randomUUID()}`
    const options: ValkeyProviderOptions = { prefix, connection, tracking: 'pubsub', ...overrides }
    const writer = await createValkeyProvider(options)
    const provider = await createValkeyProvider({
      ...options,
      connection: { ...connection, connectionName: `reader:${prefix}` }
    })
    const a = createCache({ provider: writer, closeProvider: true })
    const b = createCache({ provider, closeProvider: true })
    t.after(async () => {
      await a.close()
      await b.close()
      const keys = await admin.keys(`${prefix}:v2:*`)
      if (keys.length) {
        await admin.del(...keys)
      }
    })
    return { a, b, provider, prefix, index: `${prefix}:v2:entries` }
  }

  function peerMessage (t: TestContext, prefix: string, id: string): Promise<void> {
    const received = Promise.withResolvers<void>()
    const emit = Redis.prototype.emit
    // Observe the driver's public boundary after the target provider processes its invalidation.
    t.mock.method(Redis.prototype, 'emit', function (this: Redis, event: string | symbol, ...args: unknown[]): boolean {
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

  test('factories return ready providers and preserve values across instances', async t => {
    const { a, b, provider } = await peers(t)
    assert.equal(provider.status, 'ready')
    await a.set('ready', new Map([['key', 123n]]))
    assert.deepEqual((await b.get('ready'))?.value, new Map([['key', 123n]]))
    await a.delete('ready')
    assert.equal(await b.get('missing'), undefined)
    await a.delete('missing')
    await a.updateValidity('missing', null)
  })

  test('invalid names and pagination reject before changing entries', async t => {
    const { a, provider } = await peers(t)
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
    await assert.rejects(provider.dispatch({ type: Protocol.LIST, options: { offset: -1, limit: 1 } }, 'client'), {
      code: 'MEMORIA_INVALID_OPTIONS'
    })
    await assert.rejects(provider.dispatch({ type: 'invalid' } as unknown as ProviderOperation, 'client'), {
      code: 'MEMORIA_UNKNOWN_MESSAGE'
    })
    assert.equal((await a.get('child'))?.value, 2)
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
    assert.deepEqual(
      (await b.list({ withValues: true })).map(entry => entry.value),
      ['a', 'b', 'c']
    )
  })

  test('remote cascades handle cycles, shared descendants and newly created parents', async t => {
    const { a, b } = await peers(t)
    await a.set('a', 1, { parentIds: ['b'] })
    await a.set('b', 2, { parentIds: ['a'], ttl: 60000 })
    await a.set('c', 3, { parentIds: ['a', 'b'], tags: ['one', 'both'] })
    assert.equal((await b.get('a'))?.expiresAt, (await b.get('b'))?.expiresAt)
    assert.deepEqual(await b.children('a', { recursive: true }), ['b', 'c'])
    assert.deepEqual(
      (await b.children('a', { withValues: true })).map(entry => entry.value),
      [2, 3]
    )
    assert.deepEqual(await b.listByTags([['one', 'both'], []]), ['c'])
    await a.delete('a')
    assert.deepEqual(await b.list(), [])
  })

  test('rewrites invalidate local copies, descendants and old tag membership', async t => {
    const { a, b, prefix } = await peers(t)
    await a.set('tagged', 1, { tags: ['old'] })
    await a.set('child', 2, { parentIds: ['tagged'] })
    const previous = await b.get('tagged')
    const update = peerMessage(t, prefix, 'tagged')
    await a.set('tagged', 42, { tags: ['new'] })
    await update
    assert.equal((await b.get('tagged'))?.value, 42)
    assert.equal((await b.get('tagged'))?.createdAt, previous?.createdAt)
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
    assert.equal((await b.get('child'))?.expiresAt, at)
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
    assert.equal((await b.get('old', { allowStale: true }))?.value, 1)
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
    const before = (await a.get('child'))!
    await a.updateValidity('parent', Date.now() + 60000)
    assert.equal((await a.get('child'))?.expiresAt, before.expiresAt)
    await a.updateValidity('child', null)
    const bound = (await a.get('parent'))!.expiresAt
    assert.equal((await a.get('child'))?.expiresAt, bound)
    await a.updateValidity('child', null)
    assert.equal((await a.get('child'))?.expiresAt, bound)
    assert.deepEqual(
      (await b.children('parent', { expired: true, withValues: true })).map(entry => entry.id),
      ['child']
    )
  })

  test('a full local provider does not reject backend writes', async t => {
    const { a, b } = await peers(t, { maxEntries: 0 })
    await a.set('a', 1)
    await a.set('b', 2)
    assert.equal((await b.get('a'))?.value, 1)
    assert.equal((await b.get('b'))?.value, 2)
  })

  test('serialization failures are coded and metadata-only access bypasses decoding', async t => {
    const { a, b, prefix } = await peers(t)
    await assert.rejects(
      a.set('unsupported', () => {}),
      { code: 'MEMORIA_SERIALIZATION_FAILED' }
    )
    await a.set('corrupt', 1)
    await admin.hset(`${prefix}:v2:entry::{corrupt}`, 'value', 'not v8')
    assert.deepEqual(await b.list(), ['corrupt'])
    await assert.rejects(b.get('corrupt'), { code: 'MEMORIA_SERIALIZATION_FAILED' })
    await b.delete('corrupt')
  })

  test('backend errors in listings, traversal, validity and publication retain their causes', async t => {
    const { a, b, prefix, index } = await peers(t)
    await a.set('a', 1)
    const key = `${prefix}:v2:entry::{a}`
    await admin.set(key, 'not a hash', 'EX', 60)
    for (const operation of [() => b.get('a'), () => a.delete('a'), () => a.updateValidity('a', Date.now() + 60000)]) {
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
      serializer: {
        serialize: value => Buffer.from(String(value)),
        deserialize: bytes => {
          decoded++
          return bytes.toString()
        }
      }
    })
    await a.set('a', 'payload')
    assert.deepEqual(await b.list(), ['a'])
    assert.equal(decoded, 0)
    assert.equal((await b.get('a'))?.value, 'payload')
    assert.equal(decoded, 1)
  })

  test('native tracking invalidates local copies after external deletion', async t => {
    const { a, prefix } = await peers(t, { tracking: 'native' })
    await a.set('a', 1)
    assert.equal((await a.get('a'))?.value, 1)
    await admin.del(`${prefix}:v2:entry::{a}`)
    for (let i = 0; i < 100 && (await a.get('a')); i++) {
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
    assert.equal((await b.get('key'))?.value, 2)
  })

  test('Valkey server factories own newly created providers and borrow supplied ones', async t => {
    const provider = await createValkeyProvider({ prefix: `factory:${randomUUID()}`, connection })
    t.after(() => provider.close())
    const shared = await createValkeyServer({ name: 'shared', provider })
    await shared.close()
    assert.equal(provider.status, 'ready')
    const server = await createValkeyServer({ name: 'owned', prefix: `factory:${randomUUID()}`, connection })
    const { port1, port2 } = new (await import('node:worker_threads')).MessageChannel()
    process.emit('workerMessage', { type: Protocol.CONNECT, name: 'owned', port: port2 }, 0)
    const cache = await createWorkerCache({ messagePort: port1 })
    t.after(() => cache.close())
    t.after(() => server.close())
    await cache.set('ready', 1)
    assert.equal((await cache.get('ready'))?.value, 1)
    await cache.delete('ready')
    await cache.close()
    await server.close()
    assert.equal(server.status, 'closed')
  })
})
