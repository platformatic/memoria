import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test, describe, before, after, type TestContext } from 'node:test'
import { setTimeout } from 'node:timers/promises'
import { serialize } from 'node:v8'
import { Redis, type Cluster } from 'iovalkey'
import { Cache } from '@platformatic/memoria'
import { ValkeyProvider, createValkeyProvider, type ValkeyProviderOptions } from '../src/index.ts'
import type { ValkeyEvent } from '../src/protocol.ts'

const endpoint = process.env.MEMORIA_TEST_SERVER ?? 'redis://127.0.0.1:6379'

class ObservedProvider extends ValkeyProvider {
  #observe: (event: ValkeyEvent) => void

  constructor (options: ValkeyProviderOptions, observe: (event: ValkeyEvent) => void) {
    super(options)
    this.#observe = observe
  }

  protected override receive (event: ValkeyEvent): void {
    super.receive(event)
    this.#observe(event)
  }
}

interface Peers {
  a: Cache
  b: Cache
  provider: ValkeyProvider
  index: string
}

test('ValkeyProvider rejects ambiguous namespaces', () => {
  for (const prefix of ['', 'bad{', 'bad}', 'bad::prefix', '\udfff']) {
    assert.throws(() => new ValkeyProvider({ prefix }), { code: 'MEMORIA_INVALID_OPTIONS' })
  }
})

for (const options of [
  { tracking: 'invalid' },
  { nodes: [] },
  { cluster: {} },
  { connection: { keyPrefix: 'x' } },
  { nodes: ['localhost'], cluster: { redisOptions: { keyPrefix: 'x' } } }
]) {
  test(`ValkeyProvider rejects ${JSON.stringify(options)}`, () => {
    assert.throws(() => new ValkeyProvider({ prefix: 'test', ...options } as ValkeyProviderOptions), {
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

  async function openProvider (t: TestContext): Promise<ValkeyProvider> {
    const provider = new ValkeyProvider({ prefix: `${prefix}:${randomUUID()}`, connection })
    t.after((): Promise<void> => provider.close())
    await provider.connect()
    return provider
  }

  test('createValkeyProvider returns a connected provider', async (t): Promise<void> => {
    const provider = await createValkeyProvider<number>({ prefix: `${prefix}:factory`, connection })
    const cache = new Cache({ provider })
    t.after(async (): Promise<void> => {
      await cache.close()
      await provider.close()
    })

    assert.ok(provider instanceof ValkeyProvider)
    assert.equal(provider.status, 'ready')
    await cache.set('ready', 42)
    assert.equal((await cache.get('ready'))?.value, 42)
    await cache.delete('ready')
  })

  test('deletion and validity changes do not create missing entries', async t => {
    const provider = await openProvider(t)
    const cache = new Cache({ provider })
    t.after((): Promise<void> => cache.close())
    await cache.delete('missing')
    await cache.updateValidity('missing', null)
    assert.deepEqual(await cache.list(), [])
  })

  test('negative list offsets reject rather than shifting the page', async t => {
    const provider = await openProvider(t)
    await assert.rejects(provider['list']({ offset: -1, batchSize: 1 }), { code: 'MEMORIA_INVALID_OPTIONS' })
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

  test('Valkey rejects invalid names before writing an entry or its indexes', async t => {
    const provider = await openProvider(t)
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
    await assert.rejects(provider['write']({ ...entry, tags: ['bad::tag'] }), error)
    await assert.rejects(provider['write']({ ...entry, parentIds: [''] }), error)
    await assert.rejects(provider['read']('bad{'), error)
    await assert.rejects(provider['directChildren']('}'), error)
    await assert.rejects(provider['listByTags']([['a::b']], { offset: 0, batchSize: 1 }), error)
    assert.deepEqual(await provider['list']({ offset: 0, batchSize: 1 }), [])
  })

  test('pages break timestamp ties by identifier', async t => {
    const provider = await openProvider(t)
    for (const id of ['c', 'a', 'b']) {
      await provider['write']({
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
    assert.deepEqual(await provider['list']({ offset: 1, batchSize: 2 }), ['b', 'c'])
  })

  test('page returns full entries and preserves read errors', async (t): Promise<void> => {
    const { a, provider } = await peers(t)
    await a.set('page-entry', 'payload')
    const [entry] = await provider['page'](['page-entry'], { withValues: true })
    assert.ok(entry && typeof entry !== 'string')
    assert.equal(entry.value, 'payload')
    await assert.rejects(provider['page'](['bad{'], {}), { code: 'MEMORIA_INVALID_OPTIONS' })
  })

  test('delete and validity hooks preserve backend failures', async (t): Promise<void> => {
    const { a, provider } = await peers(t)
    await a.set('wrong-kind', 1)
    const entry = (await a.get('wrong-kind'))!
    await admin.set(provider['entryKey'](entry.id), 'not a hash', 'EX', 60)
    const isWrongType = (error: unknown): boolean =>
      error instanceof Error &&
      'code' in error &&
      error.code === 'MEMORIA_STORAGE_ERROR' &&
      String(error.cause).includes('WRONGTYPE')
    await assert.rejects(provider['forget'](entry), isWrongType)
    await assert.rejects(provider['applyValidity'](entry, null, a.id), isWrongType)
  })

  test('expiration is local only and command failures in publish retain their cause', async (t): Promise<void> => {
    const provider = await openProvider(t)
    const listener = t.mock.fn()
    provider.subscribe(listener)
    const cause = new Error('publication failed')
    const publish = t.mock.method(Redis.prototype, 'publish', async (): Promise<never> => {
      throw cause
    })

    const event = { type: 'expire' as const, id: 'old', source: provider.id }
    await provider['publish'](event)
    assert.equal(publish.mock.callCount(), 0)
    assert.deepEqual(listener.mock.calls[0].arguments, [event])
    await assert.rejects(provider['publish']({ ...event, type: 'create' }), { code: 'MEMORIA_STORAGE_ERROR', cause })
    assert.equal(publish.mock.callCount(), 1)
  })

  test('corrupt stored bytes fail only reads that request the value', async t => {
    const provider = await openProvider(t)
    await provider['write']({
      id: 'a',
      value: 1,
      parentIds: [],
      tags: [],
      createdAt: 1,
      updatedAt: 1,
      expiresAt: null,
      staleAt: null
    })
    await admin.hset(provider['entryKey']('a'), 'value', 'invalid v8 data')
    assert.equal((await provider['readEntry']('a'))?.id, 'a')
    await assert.rejects(provider['readEntry']('a', true), { code: 'MEMORIA_SERIALIZATION_FAILED' })
    const cache = new Cache({ provider })
    t.after((): Promise<void> => cache.close())
    await cache.delete('a')
  })

  test('individual pipeline errors propagate even if exec itself succeeds', async t => {
    const provider = await openProvider(t)
    const key = provider['entryKey']('wrong-type')
    await admin.set(key, 'not a hash', 'EX', 60)
    await assert.rejects(
      provider['write']({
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
    const provider = new ValkeyProvider({ prefix, connection })
    t.mock.method(Redis.prototype, 'call', async () => [null])
    await assert.rejects(provider.connect(), { code: 'MEMORIA_STORAGE_ERROR', message: /HSETEX/ })
    assert.equal(provider.status, 'initializing')
  })

  test('Valkey retries with the same provider after startup failure', async t => {
    const provider = new ValkeyProvider({ prefix, connection })
    const cache = new Cache({ provider })
    t.after(() => cache.close())
    t.after((): Promise<void> => provider.close())
    t.mock.method(
      Redis.prototype,
      'call',
      async () => {
        throw new Error('temporary backend failure')
      },
      { times: 1 }
    )
    await assert.rejects(provider.connect(), { code: 'MEMORIA_STORAGE_ERROR' })

    await provider.connect()
    await cache.set('retry', 42, { ttl: 60000 })
    assert.equal((await cache.get('retry'))?.value, 42)
    await cache.delete('retry')
  })

  test('a driver ending before ready rejects initialization', async t => {
    t.mock.method(Redis.prototype, 'connect', async function (this: Redis) {
      this.emit('end')
    })
    const provider = new ValkeyProvider({ prefix, connection })
    await assert.rejects(provider.connect(), { code: 'MEMORIA_STORAGE_ERROR', message: /ended before it was ready/ })
    assert.equal(provider.status, 'initializing')
  })

  test('a connected provider accepts repeated connect calls but rejects them after close', async (): Promise<void> => {
    const provider = new ValkeyProvider({ prefix: `${prefix}:connect-state`, connection })
    await assert.rejects(provider['readEntry']('a'), { code: 'MEMORIA_NOT_INITIALIZED' })
    try {
      const connecting = provider.connect()
      assert.equal(provider.connect(), connecting)
      await connecting
      await provider.connect()
      assert.equal(provider.status, 'ready')
    } finally {
      await provider.close()
    }

    await assert.rejects(provider.connect(), { code: 'MEMORIA_CLOSED' })
    await assert.rejects(provider['readEntry']('a'), { code: 'MEMORIA_CLOSED' })
  })

  test('closing during connect prevents the provider from becoming ready', async (): Promise<void> => {
    const initialized = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    class SlowProvider extends ValkeyProvider {
      protected override async createClient (): Promise<Redis | Cluster> {
        const client = await super.createClient()
        initialized.resolve()
        await release.promise
        return client
      }
    }

    const provider = new SlowProvider({ prefix: `${prefix}:connect-close`, connection })
    const connecting = assert.rejects(provider.connect(), { code: 'MEMORIA_CLOSED' })
    await initialized.promise
    const closing = provider.close()
    try {
      assert.equal(provider.status, 'closing')
    } finally {
      release.resolve()
      await Promise.all([connecting, closing])
    }
    assert.equal(provider.status, 'closed')
  })

  test('connection cleanup warnings do not replace the original failure', async (t): Promise<void> => {
    const cleanup = new Error('cleanup failed')
    class FailingProvider extends ValkeyProvider {
      protected override disconnect (): void {
        super.disconnect()
        throw cleanup
      }
    }

    const warn = t.mock.method(process, 'emitWarning', (): void => {})
    t.mock.method(Redis.prototype, 'connect', async function (this: Redis): Promise<void> {
      this.emit('end')
    })
    const provider = new FailingProvider({ prefix: `${prefix}:connect-failure`, connection })
    await assert.rejects(provider.connect(), { code: 'MEMORIA_STORAGE_ERROR', message: /ended before it was ready/ })
    assert.deepEqual(
      warn.mock.calls.map((call): unknown => call.arguments[0]),
      [cleanup]
    )
    assert.equal(provider.status, 'initializing')
  })

  test('changing cluster membership drops local copies only when membership changes', async t => {
    const events: unknown[] = []
    const provider = new ObservedProvider({ prefix, tracking: 'pubsub' }, (event): void => {
      events.push(event)
    })
    t.after((): Promise<void> => provider.close())
    await provider['syncSubscriptions']([admin])
    events.length = 0
    await provider['syncSubscriptions']([admin])
    assert.deepEqual(events, [])
    await provider['syncSubscriptions']([])
    assert.deepEqual(events, [{ type: 'invalidate', id: null }])
  })

  test('a malformed publication does not suppress the next valid event', async t => {
    const provider = await openProvider(t)
    const delivered = Promise.withResolvers<string>()
    provider.subscribe(event => {
      if (event.id !== null) {
        delivered.resolve(event.id)
      }
    })
    const channel = provider['entryKey']('a').split('entry::{')[0] + 'events'
    await admin.publish(channel, 'not json')
    await admin.publish(
      channel,
      JSON.stringify({ sender: 'other', event: { type: 'create', id: 'ok', source: 'client' } })
    )
    assert.equal(await delivered.promise, 'ok')
  })

  async function peers (t: TestContext): Promise<Peers> {
    const options = { prefix: `${prefix}:${randomUUID()}`, connection, tracking: 'pubsub' as const }
    const index = `${options.prefix}:v2:entries`
    const writer = new ValkeyProvider(options)
    const provider = new ValkeyProvider(options)
    const a = new Cache({ provider: writer })
    const b = new Cache({ provider })
    t.after(async (): Promise<void> => {
      try {
        await Promise.all([a.close(), b.close()])
      } finally {
        await Promise.all([writer.close(), provider.close()])
      }
    })
    await Promise.all([writer.connect(), provider.connect()])
    return { a, b, provider, index }
  }

  test('serializable values and arbitrary identifiers survive a round trip', async t => {
    const { a, b, provider } = await peers(t)
    const id = '特殊:🍐'
    const value = new Map([['key', 123n]])
    await a.set('root', 1)
    await a.set(id, value, { parentIds: ['root'], tags: ['all', 'tag:1'] })
    assert.equal((await provider['readEntry'](id))?.value, undefined)
    assert.deepEqual(await b.listByTags([['all', 'tag:1'], []]), [id])
    assert.deepEqual(await b.children('root', { recursive: true }), [id])
    assert.deepEqual((await b.get(id))?.value, value)
    await a.delete('root')
  })

  test('a Valkey read checks the local copy before the backend', async (t): Promise<void> => {
    const { b, provider } = await peers(t)
    await b.set('local', 1)
    await admin.hset(provider['entryKey']('local'), 'value', serialize(2))
    assert.equal((await b.get('local'))?.value, 1)

    provider['receive']({ type: 'invalidate', id: null })
    assert.equal((await b.get('local'))?.value, 2)
  })

  for (const invalidation of ['update', 'global']) {
    test(`a pending read cannot restore a stale copy after ${invalidation} invalidation`, async (t): Promise<void> => {
      const { a, b, provider } = await peers(t)
      await b.set('late-read', 1)
      provider['deleteLocalEntry']('late-read')

      const captured = Promise.withResolvers<void>()
      const release = Promise.withResolvers<void>()
      const readEntry = provider['readEntry'].bind(provider)
      t.mock.method(
        provider as unknown as Record<'readEntry', ValkeyProvider['readEntry']>,
        'readEntry',
        async (id: string, withValue?: boolean): ReturnType<ValkeyProvider['readEntry']> => {
          const oldEntry = await readEntry(id, withValue)
          captured.resolve()
          await release.promise
          return oldEntry
        },
        { times: 1 }
      )

      const pending = b.get('late-read')
      await captured.promise
      try {
        if (invalidation === 'update') {
          const updated = Promise.withResolvers<void>()
          b.subscribe((event): void => {
            if (event.type === 'update' && event.id === 'late-read') {
              updated.resolve()
            }
          })
          await a.set('late-read', 2)
          await updated.promise
        } else {
          await admin.hset(provider['entryKey']('late-read'), 'value', serialize(2))
          provider['receive']({ type: 'invalidate', id: null })
        }
      } finally {
        release.resolve()
        await pending
      }
      assert.equal((await b.get('late-read'))?.value, 2)
    })
  }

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
    const { a, provider, index } = await peers(t)
    const id = 'child'
    await a.set('root', 1)
    await a.set(id, 2, { parentIds: ['root'] })
    const at = Date.now() + 60000
    await a.updateValidity('root', at)
    assert.equal((await provider['readEntry'](id))?.expiresAt, at)
    assert.deepEqual(await admin.call('HPEXPIRETIME', index, 'FIELDS', 1, id), [at])
    await a.updateValidity('root', null)
    await a.updateValidity(id, null)
    assert.deepEqual(await admin.call('HPTTL', index, 'FIELDS', 1, id), [-1])
    // Use an absolute past deadline; the server may be running on a different clock.
    await a.updateValidity('root', 0)
    const root = await provider['readEntry']('root')
    assert.ok(!root || (root.expiresAt !== null && root.expiresAt <= Date.now()))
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
    const provider = new ValkeyProvider<string>({
      prefix: `${prefix}:codec`,
      connection,
      serializer: {
        serialize: (value): Buffer => Buffer.from(value),
        deserialize: (bytes): string => {
          decoded++
          return bytes.toString()
        }
      }
    })
    t.after((): Promise<void> => provider.close())
    await provider.connect()
    await provider['write']({
      id: 'a',
      tags: [],
      parentIds: [],
      value: 'payload',
      createdAt: 1,
      updatedAt: 2,
      staleAt: null,
      expiresAt: null
    })
    assert.equal((await provider['readEntry']('a'))?.value, undefined)
    assert.deepEqual(await provider['list']({ offset: 0, batchSize: 1 }), ['a'])
    assert.equal(decoded, 0)
    assert.equal((await provider['readEntry']('a', true))?.value, 'payload')
    assert.equal(decoded, 1)
    const cache = new Cache({ provider })
    t.after((): Promise<void> => cache.close())
    await cache.delete('a')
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
    const provider = new ValkeyProvider(options)
    const native = new ValkeyProvider({ ...options, tracking: 'native' })
    t.after((): Promise<[void, void]> => Promise.all([provider.close(), native.close()]))
    await provider.connect()
    await assert.rejects(native.connect(), { code: 'MEMORIA_STORAGE_ERROR' })
  })

  test('subscription reconnect invalidates local copies and resumes publications', async t => {
    const options = {
      prefix: `${prefix}:reconnect`,
      connection: { ...connection, connectionName: prefix },
      tracking: 'pubsub' as const
    }
    const restored = Promise.withResolvers<void>()
    const published = Promise.withResolvers<void>()
    let invalidations = 0
    let connected = false
    const provider = new ObservedProvider(options, (event): void => {
      if (connected && event.type === 'invalidate' && event.id === null && ++invalidations === 2) {
        restored.resolve()
      }
      if (event.type === 'create' && event.id === 'after') {
        published.resolve()
      }
    })
    const writer = new ValkeyProvider(options)
    t.after((): Promise<[void, void]> => Promise.all([provider.close(), writer.close()]))
    await Promise.all([provider.connect(), writer.connect()])
    connected = true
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
    await writer['publish']({ type: 'create', id: 'after', source: writer.id })
    await published.promise
  })

  test('native tracking observes out-of-band deletes without publishing cache events', async t => {
    const provider = new ValkeyProvider({ prefix: `${prefix}:native`, connection, tracking: 'native' })
    const cache = new Cache({ provider })
    t.after(() => cache.close())
    t.after((): Promise<void> => provider.close())
    await provider.connect()
    await cache.set('a', 1)
    assert.equal((await cache.get('a'))?.value, 1)
    const events: string[] = []
    cache.subscribe((event): void => {
      events.push(event.type)
    })
    const key = `${prefix}:native:v2:entry::{a}`
    await admin.del(key)
    for (let i = 0; i < 100 && (await cache.get('a')); i++) {
      await setTimeout(5)
    }
    assert.equal(await cache.get('a'), undefined)
    assert.deepEqual(events, [])
    await cache.list()
  })
})
