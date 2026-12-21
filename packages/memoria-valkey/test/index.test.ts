import { Cluster, Redis } from 'iovalkey'
import assert from 'node:assert/strict'
import { test, describe } from 'node:test'
import {
  MemoryCache,
  Protocol,
  createWorkerCache,
  createWorkerServer,
  type Entry,
  type Cache
} from '@platformatic/memoria'
import { createValkeyCache, ValkeyCache } from '../src/index.ts'
import { setImmediate } from 'node:timers/promises'
import { mockDriver, storedEntry } from './driver.ts'
import msgpack5 from 'msgpack5'
import { registerHooks } from 'node:module'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { MessageChannel } from 'node:worker_threads'
import { attachPort } from '../../memoria/test/ports.ts'

const codec = msgpack5({ mapExtension: 0x4d })
const serialize = (value: unknown): Buffer => codec.encode(value)
const deserialize = (bytes: Buffer): unknown => codec.decode(bytes)

const numberSchema = {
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

test('pruning repairs concurrent writes and ignores prefixes removed by peers', async t => {
  mockDriver(t)
  t.mock.method(Redis.prototype, 'smembers', async () => ['writer', 'peer'])
  t.mock.method(Redis.prototype, 'srem', async (_: string, prefix: string) => Number(prefix === 'writer'))
  let writerReads = 0
  t.mock.method(Redis.prototype, 'hlen', async (key: string) =>
    key.startsWith('writer:') ? Number(writerReads++ > 0) : 0)
  const restore = t.mock.method(Redis.prototype, 'sadd', async () => 1)
  await using cache = await createValkeyCache({ prefix: 'test' })
  assert.deepEqual(await cache.pruneEmptyCaches(), [])
  assert.deepEqual(restore.mock.calls[0].arguments, ['memoria:v2:caches', 'writer'])
})

test('failed discovery reuses the connection without disconnecting it', async t => {
  const driver = mockDriver(t)
  const cause = new Error('Unavailable')
  t.mock.method(Cluster.prototype, 'smembers', async () => { throw cause })
  await using cache = await createValkeyCache({ prefix: 'test', nodes: ['localhost'], cluster: { redisOptions: {} } })
  const disconnect = t.mock.method(Cluster.prototype, 'disconnect', () => {})
  await assert.rejects(cache.listCaches(), {
    code: 'MEMORIA_STORAGE_ERROR', cause
  })
  assert.equal(driver.clusters[0].options.clusterRetryStrategy?.(1), null)
  assert.equal(driver.clusters.length, 1)
  assert.equal(disconnect.mock.callCount(), 0)
})

test('discovery via workers bypasses value schemas and reuses the hosted client', async t => {
  const driver = mockDriver(t)
  t.mock.method(Redis.prototype, 'smembers', async () => ['active', 'empty'])
  t.mock.method(Redis.prototype, 'hlen', async (key: string) => Number(key.startsWith('active:')))
  t.mock.method(Redis.prototype, 'srem', async () => 1)
  await using cache = await createValkeyCache({ prefix: 'test' })
  await using server = await createWorkerServer({ cache, name: 'discovery' })
  await using client = await createWorkerCache({
    messagePort: attachPort('discovery'),
    schema: {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: () => { throw new Error('Discovery must not validate values.') }
      }
    }
  })
  assert.equal(server.status, 'ready')
  assert.deepEqual(await client.listCaches(), [{ prefix: 'active', size: 1 }])
  assert.deepEqual(await client.pruneEmptyCaches(), ['empty'])
  assert.equal(driver.clients.length, 1)
})

test('discovery observes connection and closed lifecycle errors', async t => {
  mockDriver(t)
  const cache = new ValkeyCache({ prefix: 'test' })
  await assert.rejects(cache.listCaches(), { code: 'MEMORIA_NOT_CONNECTED' })
  await assert.rejects(cache.pruneEmptyCaches(), { code: 'MEMORIA_NOT_CONNECTED' })
  await cache.close()
  await assert.rejects(cache.listCaches(), { code: 'MEMORIA_CLOSED' })
})

test('discovery bounds registry concurrency for listing and pruning', async t => {
  mockDriver(t)
  const prefixes = Array.from({ length: 40 }, (_, i) => `cache-${i}`)
  t.mock.method(Redis.prototype, 'smembers', async () => prefixes)
  t.mock.method(Redis.prototype, 'srem', async () => 1)
  let active = 0
  let peak = 0
  let size = 1
  const reads = t.mock.method(Redis.prototype, 'hlen', async () => {
    peak = Math.max(peak, ++active)
    try {
      await setImmediate()
      return size
    } finally {
      active--
    }
  })
  await using cache = await createValkeyCache({ prefix: 'test' })

  assert.deepEqual(await cache.listCaches(), prefixes.map(prefix => ({ prefix, size: 1 })))
  assert.equal(peak, 16)
  assert.equal(active, 0)
  assert.equal(reads.mock.callCount(), 40)

  size = 0
  peak = 0
  assert.deepEqual(await cache.pruneEmptyCaches(), prefixes)
  assert.equal(peak, 16)
  assert.equal(active, 0)
  assert.equal(reads.mock.callCount(), 120)
})

test('discovery drains registry reads after a command failure before closing', async t => {
  const driver = mockDriver(t)
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<number>()
  const cause = new Error('Registry read failed.')
  t.mock.method(Redis.prototype, 'smembers', async () => ['pending', 'failed', 'queued'])
  const reads = t.mock.method(Redis.prototype, 'hlen', async (key: string) => {
    if (key.startsWith('failed:')) {
      throw cause
    }
    started.resolve()
    return release.promise
  })
  const cache = await createValkeyCache({ prefix: 'test' })
  const listing = cache.listCaches()
  const rejected = assert.rejects(listing, { code: 'MEMORIA_STORAGE_ERROR', cause })
  await started.promise
  await setImmediate()
  const disconnect = t.mock.method(driver.clients[0], 'disconnect', () => {})
  const closing = cache.close()
  assert.equal(disconnect.mock.callCount(), 0)
  release.resolve(1)
  await rejected
  await closing
  assert.equal(reads.mock.callCount(), 2)
  assert.equal(disconnect.mock.callCount(), 1)
})

test('discovery cannot return a result from a disconnected client', async t => {
  const driver = mockDriver(t)
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<string[]>()
  t.mock.method(Redis.prototype, 'smembers', () => {
    started.resolve()
    return release.promise
  })
  const cache = await createValkeyCache({ prefix: 'test', reconnectAttempts: 0 })
  const listing = cache.listCaches()
  const rejected = assert.rejects(listing, { code: 'MEMORIA_DISCONNECTED' })
  await started.promise
  driver.clients[0].emit('end')
  release.resolve([])
  await rejected
  await cache.close()
})

test('tag deletion and single-root cascades share a bounded concurrency budget', async t => {
  const driver = mockDriver(t)
  await using cache = await createValkeyCache({ prefix: 'parallel' })
  const children = Array.from({ length: 40 }, (_, i) => `child-${i}`)
  const graph = new Map([
    ['root', children],
    ...children.map(id => [id, ['shared']] as [string, string[]]),
    ['shared', ['root']]
  ])
  let reading = 0
  let peakReads = 0
  let deleting = 0
  let peakDeletes = 0
  t.mock.method(Redis.prototype, 'hgetall', async (key: string) => {
    reading++
    peakReads = Math.max(peakReads, reading)
    await setImmediate()
    reading--
    const ids = key.endsWith('tag::remove')
      ? ['root', 'child-0']
      : graph.get(key.slice('parallel:v2:entry:children::{'.length, -1)) ?? []
    return Object.fromEntries(ids.map(id => [id, '1']))
  })
  t.mock.method(Redis.prototype, 'exists', async (key: string) => Number(driver.entries.has(key)))
  t.mock.method(Redis.prototype, 'hdel', async () => 1)
  t.mock.method(Redis.prototype, 'del', async (key: string) => Number(driver.entries.delete(key)))
  const published: string[] = []
  t.mock.method(Redis.prototype, 'publish', async (_: string, payload: string) => {
    deleting++
    peakDeletes = Math.max(peakDeletes, deleting)
    await setImmediate()
    deleting--
    const message = JSON.parse(payload)
    published.push(message.event.id)
    return 1
  })

  for (const byTags of [false, true]) {
    published.length = 0
    for (const id of graph.keys()) {
      driver.entries.set(`parallel:v2:entry::{${id}}`, storedEntry(id, 1))
    }
    if (byTags) {
      await cache.deleteByTags(['remove'])
    } else {
      await cache.delete('root')
    }
    assert.equal(driver.entries.size, 0)
    assert.equal(published.length, graph.size)
    assert.equal(new Set(published).size, graph.size)
  }
  assert.ok(peakReads > 1 && peakReads <= 16)
  assert.ok(peakDeletes > 1 && peakDeletes <= 16)
})

test('failed parallel deletion drains accepted work before close disconnects', async t => {
  const driver = mockDriver(t)
  const ids = Array.from({ length: 40 }, (_, i) => `child-${i}`)
  for (const id of ['root', ...ids]) {
    driver.entries.set(`drain:v2:entry::{${id}}`, storedEntry(id, 1))
  }
  t.mock.method(Redis.prototype, 'hgetall', async (key: string) =>
    key.endsWith('{root}') ? Object.fromEntries(ids.map(id => [id, '1'])) : {})
  t.mock.method(Redis.prototype, 'exists', async () => 1)
  t.mock.method(Redis.prototype, 'hdel', async () => 1)
  t.mock.method(Redis.prototype, 'del', async () => 1)
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  const cause = new Error('Deletion failed.')
  let active = 0
  t.mock.method(Redis.prototype, 'publish', async (_: string, payload: string) => {
    active++
    started.resolve()
    await release.promise
    active--
    if (JSON.parse(payload).event.id === 'child-0') {
      throw cause
    }
    return 1
  })
  const cache = await createValkeyCache({ prefix: 'drain' })
  const deletion = cache.delete('root')
  const rejected = assert.rejects(deletion, { code: 'MEMORIA_STORAGE_ERROR', cause })
  await started.promise
  await setImmediate()
  assert.equal(active, 16)
  const disconnect = t.mock.method(driver.clients[0], 'disconnect', () => {
    assert.equal(active, 0)
  })
  const closing = cache.close()
  assert.equal(disconnect.mock.callCount(), 0)
  release.resolve()
  await rejected
  await closing
  assert.equal(disconnect.mock.callCount(), 1)
})

test('closing waits for a pending metadata read before disconnecting', async t => {
  const driver = mockDriver(t)
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<(Buffer | null)[]>()
  t.mock.method(Redis.prototype, 'hmgetBuffer', () => {
    started.resolve()
    return release.promise
  })
  await using cache = await createValkeyCache({ prefix: 'metadata' })
  const reading = cache.getMetadata('a')
  await started.promise
  const disconnect = t.mock.method(driver.clients[0], 'disconnect')
  const closing = cache.close()

  // Let shutdown reach its pending-request barrier before completing the read.
  try {
    await setImmediate()
    assert.equal(cache.status, 'closing')
    assert.equal(disconnect.mock.callCount(), 0)
  } finally {
    release.resolve([serialize({ version: 1 }), null, null])
  }

  assert.deepEqual(await reading, { version: 1 })
  await closing
  assert.equal(cache.status, 'closed')
  assert.equal(disconnect.mock.callCount(), 1)
})

test('metadata bypasses the value codec and reports malformed payloads', async t => {
  const driver = mockDriver(t)
  await using cache = await createValkeyCache({ prefix: 'data', serializer: serialize, deserializer: () => assert.fail() })
  const entry = storedEntry('a', 1)
  entry.metadata = { version: 1 }
  driver.entries.set('data:v2:entry::{a}', entry)
  assert.deepEqual(await cache.getMetadata('a'), entry.metadata)
  entry.staleAt = 1
  assert.equal(await cache.getMetadata('a'), undefined)
  assert.deepEqual(await cache.getMetadata('a', { allowStale: true }), entry.metadata)

  const invalid = { code: 'MEMORIA_SERIALIZATION_FAILED' }
  const cyclic: unknown[] = []
  cyclic.push(cyclic)
  await assert.rejects(cache.updateMetadata('a', cyclic), invalid)
  t.mock.method(driver.clients[0], 'hmgetBuffer', async () => [Buffer.from([0xd9]), null, null])
  await assert.rejects(cache.getMetadata('a'), invalid)
})

describe('schema validation', () => {
  test('invalid schemas reject construction', () => {
    assert.throws(() => new ValkeyCache({ prefix: 'schema', schema: {} as never }), {
      code: 'MEMORIA_INVALID_OPTIONS'
    })
  })

  test('invalid writes reject before contacting storage or invalidating copies', async t => {
    const driver = mockDriver(t)
    const cache = await createValkeyCache({ prefix: 'schema', schema: numberSchema })
    t.after(() => cache.close())
    driver.entries.set('schema:v2:entry::{a}', storedEntry('a', 1))
    await assert.rejects(cache.set('a', -1), { code: 'MEMORIA_VALIDATION_FAILED' })
    assert.deepEqual(driver.reads, [])
    const entry = await cache.get('a')
    assert.equal(entry?.value, 1)
  })

  test('both backend values and internal cache hits are validated', async t => {
    const driver = mockDriver(t)
    const internal = new MemoryCache<Entry<number>>()
    const cache = await createValkeyCache({
      prefix: 'schema',
      schema: numberSchema,
      cache: internal,
      closeCache: true
    })
    t.after(() => cache.close())
    const key = 'schema:v2:entry::{a}'
    driver.entries.set(key, storedEntry('a', -1))
    await assert.rejects(cache.get('a'), { code: 'MEMORIA_VALIDATION_FAILED' })
    assert.deepEqual(await internal.list(), [])
    driver.entries.set(key, storedEntry('a', 1))
    const first = await cache.get('a')
    const hit = await cache.get('a')
    assert.equal(first?.value, 1)
    assert.equal(hit?.value, 1)
    const ids = await internal.list()
    const copy = await internal.get(ids[0])
    assert.ok(copy)
    copy.value.value = -1
    await assert.rejects(cache.get('a'), { code: 'MEMORIA_VALIDATION_FAILED' })
  })
})

describe('command reconnection', { timeout: 5000 }, () => {
  test('a replacement interrupted during deletion never starts the write', async t => {
    const driver = mockDriver(t)
    driver.entries.set('replace:v2:entry::{a}', storedEntry('a', 1))
    await using cache = await createValkeyCache({ prefix: 'replace', reconnectInterval: 0 })
    const started = Promise.withResolvers<void>()
    const children = Promise.withResolvers<Record<string, string>>()
    t.mock.method(driver.clients[0], 'hgetall', () => {
      started.resolve()
      return children.promise
    })
    const pipeline = t.mock.method(Redis.prototype, 'pipeline')
    const restored = Promise.withResolvers<void>()
    cache.onReconnect(restored.resolve)
    const pending = assert.rejects(cache.set('a', 2), { code: 'MEMORIA_DISCONNECTED' })
    await started.promise
    driver.clients[0].emit('close')
    await restored.promise

    // Even a late successful reply must not resume deletion on the new client.
    children.resolve({})
    await pending
    assert.equal(driver.reads.length, 1)
    assert.equal(pipeline.mock.callCount(), 0)
  })

  test('immediate close prevents a pending connection from opening sockets', async t => {
    const driver = mockDriver(t)
    const cache = new ValkeyCache({ prefix: 'cancel' })
    const connecting = assert.rejects(cache.connect(), { code: 'MEMORIA_CLOSED' })
    await Promise.all([connecting, cache.close()])
    assert.equal(driver.clients.length, 0)
  })

  test('connection loss during shutdown interrupts a pending command without reconnecting', async t => {
    const driver = mockDriver(t)
    const cache = await createValkeyCache({ prefix: 'drain' })
    const started = Promise.withResolvers<void>()
    const reply = Promise.withResolvers<null[]>()
    t.mock.method(driver.clients[0], 'hmgetBuffer', () => {
      started.resolve()
      return reply.promise
    })
    const pending = assert.rejects(cache.get('pending'), { code: 'MEMORIA_DISCONNECTED' })
    await started.promise
    const closing = cache.close()
    driver.clients[0].emit('close')
    reply.reject(new Error('Connection is closed.'))
    await Promise.all([pending, closing])
    assert.equal(cache.status, 'closed')
    assert.equal(driver.clients.length, 1)
  })

  test('disabling retries preserves the disconnect error even when subscriber cleanup fails', async t => {
    const driver = mockDriver(t)
    const cache = await createValkeyCache({ prefix: 'disabled', reconnectAttempts: 0 })
    const failure = new Error('Subscriber cleanup failed.')
    const warning = t.mock.method(process, 'emitWarning', (): void => {})
    t.mock.method(driver.subscribers[0], 'disconnect', (): never => {
      throw failure
    })
    const closed = Promise.withResolvers<Error | undefined>()
    cache.onClose(closed.resolve)
    driver.clients[0].emit('close')
    const error = await closed.promise
    assert.ok(error && 'code' in error)
    assert.equal(error.code, 'MEMORIA_DISCONNECTED')
    assert.equal(warning.mock.calls[0].arguments[0], failure)
    assert.equal(driver.clients.length, 1)
  })

  test('closing from the backoff callback cancels recovery', async t => {
    const driver = mockDriver(t)
    const cache = await createValkeyCache({
      prefix: 'cancel',
      reconnectInterval: (): number => {
        cache.close()
        return 0
      }
    })
    driver.clients[0].emit('close')
    await cache.close()
    assert.equal(cache.status, 'closed')
    assert.equal(driver.clients.length, 1)
  })

  test('a validation completed after reconnection never sends the old write', async t => {
    const driver = mockDriver(t)
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const cache = await createValkeyCache({
      prefix: 'retry',
      reconnectAttempts: Infinity,
      reconnectInterval: 0,
      schema: {
        '~standard': {
          version: 1,
          vendor: 'test',
          async validate (value: unknown) {
            started.resolve()
            await release.promise
            return { value }
          }
        }
      }
    })
    t.after(() => cache.close())
    const removed = t.mock.fn()
    cache.onDisconnect(removed)()
    cache.onReconnect(removed)()
    const lost = t.mock.fn()
    cache.onDisconnect(lost)
    const pending = assert.rejects(cache.set('old', 1), { code: 'MEMORIA_DISCONNECTED' })
    await started.promise
    driver.clients[0].emit('close')
    assert.equal(cache.status, 'reconnecting')
    assert.equal(lost.mock.calls[0].arguments[0].code, 'MEMORIA_DISCONNECTED')
    const restored = Promise.withResolvers<void>()
    cache.onReconnect(restored.resolve)
    await assert.rejects(cache.get('old'), { code: 'MEMORIA_DISCONNECTED' })
    await assert.rejects(cache.connect(), { code: 'MEMORIA_DISCONNECTED' })
    await restored.promise
    release.resolve()
    await pending
    assert.deepEqual(driver.reads, [])
    assert.equal(cache.status, 'ready')
    assert.equal(lost.mock.callCount(), 1)
    assert.equal(removed.mock.callCount(), 0)
    assert.equal(driver.clients.length, 2)
    assert.equal(driver.subscribers.length, 2)
    assert.equal(driver.clients[1].options.enableOfflineQueue, false)
    assert.equal(driver.clients[1].options.autoResendUnfulfilledCommands, false)
  })

  test('recovery clears copies, waits for subscriptions and resets backoff after success', async t => {
    const driver = mockDriver(t)
    const key = 'retry:v2:entry::{a}'
    const attempts: number[] = []
    const cache = await createValkeyCache({
      prefix: 'retry',
      reconnectAttempts: 2,
      reconnectInterval: attempt => {
        attempts.push(attempt)
        return 0
      }
    })
    t.after(() => cache.close())
    driver.entries.set(key, storedEntry('a', 1))
    const first = await cache.get('a')
    assert.equal(first?.value, 1)
    driver.entries.set(key, storedEntry('a', 2))
    t.mock.method(Redis.prototype, 'call', async () => [null], { times: 1 })
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<number>()
    t.mock.method(Redis.prototype, 'subscribe', () => {
      started.resolve()
      return release.promise
    })
    const restored = Promise.withResolvers<void>()
    cache.onReconnect(restored.resolve)
    driver.clients[0].emit('end')
    await started.promise
    await assert.rejects(cache.get('a'), { code: 'MEMORIA_DISCONNECTED' })
    release.resolve(1)
    await restored.promise
    const fresh = await cache.get('a')
    assert.equal(fresh?.value, 2)
    const again = Promise.withResolvers<void>()
    cache.onReconnect(again.resolve)
    driver.clients[2].emit('close')
    await again.promise
    assert.deepEqual(attempts, [1, 2, 1])
  })

  test('a lost cluster primary rebuilds every subscription', async t => {
    const driver = mockDriver(t, 2)
    await using cache = await createValkeyCache({ prefix: 'cluster', nodes: ['localhost'], reconnectInterval: 0 })
    const cluster = driver.clusters[0]
    assert.equal(cluster.options.clusterRetryStrategy!(1), null)
    assert.equal(cluster.options.retryDelayOnFailover, 0)
    cluster.emit('-node', new Redis({ lazyConnect: true }))
    assert.equal(cache.status, 'ready')
    const restored = Promise.withResolvers<void>()
    cache.onReconnect(restored.resolve)

    // A nested disconnect would clear the pool before the second removal.
    const pool = new Set(driver.nodes)
    const disconnect = t.mock.method(cluster, 'disconnect', () => pool.clear())
    for (const node of driver.nodes) {
      assert.ok(pool.delete(node))
      cluster.emit('-node', node)
      assert.equal(cache.status, 'reconnecting')
      assert.equal(disconnect.mock.callCount(), 0)
    }
    cluster.emit('refresh')

    await restored.promise
    assert.equal(disconnect.mock.callCount(), 1)
    assert.equal(driver.clusters.length, 2)
    assert.equal(driver.subscribers.length, 4)
    assert.equal(cache.status, 'ready')
  })

  test('exhaustion closes permanently with the last failure', async t => {
    const driver = mockDriver(t)
    const cache = await createValkeyCache({ prefix: 'retry', reconnectAttempts: 1, reconnectInterval: 0 })
    const closed = Promise.withResolvers<Error | undefined>()
    cache.onClose(closed.resolve)
    t.mock.method(Redis.prototype, 'call', async () => [null])
    driver.clients[0].emit('close')
    const error = await closed.promise
    assert.ok(error && 'code' in error)
    assert.equal(error.code, 'MEMORIA_STORAGE_ERROR')
    assert.equal(driver.clients.length, 2)
    await assert.rejects(cache.get('a'), { code: 'MEMORIA_CLOSED' })
  })

  test('close interrupts a reconnect in progress', async t => {
    const driver = mockDriver(t)
    const cache = await createValkeyCache({ prefix: 'retry', reconnectInterval: 0 })
    const started = Promise.withResolvers<void>()
    t.mock.method(Redis.prototype, 'connect', () => {
      started.resolve()
      return new Promise<void>(() => {})
    })
    driver.clients[0].emit('close')
    await started.promise
    await cache.close()
    assert.equal(cache.status, 'closed')
  })

  test('invalid delays stop retries and reject invalid configuration', async t => {
    const driver = mockDriver(t)
    assert.throws(() => new ValkeyCache({ prefix: 'retry', reconnectInterval: -1 }), {
      code: 'MEMORIA_INVALID_OPTIONS'
    })
    const cache = await createValkeyCache({ prefix: 'retry', reconnectInterval: () => -1 })
    const closed = Promise.withResolvers<Error | undefined>()
    cache.onClose(closed.resolve)
    driver.clients[0].emit('close')
    const error = await closed.promise
    assert.ok(error && 'code' in error)
    assert.equal(error.code, 'MEMORIA_INVALID_OPTIONS')
    assert.equal(driver.clients.length, 1)
  })
})

describe('lifecycle', () => {
  for (const closeCache of [false, true]) {
    test(`await using closes Valkey connections and respects cache ownership (owned: ${closeCache})`, async t => {
      const driver = mockDriver(t)
      const internal = new MemoryCache<Entry<number>>()
      t.after(() => internal.close())
      const closeInternal = t.mock.method(internal, 'close')
      let disposed: Cache<number>
      {
        await using cache = await createValkeyCache<number>({ prefix: 'dispose', cache: internal, closeCache })
        disposed = cache
        driver.entries.set('dispose:v2:entry::{a}', storedEntry('a', 1))
        const entry = await cache.get('a')
        assert.equal(entry?.value, 1)
      }

      assert.equal(disposed.status, 'closed')
      assert.equal(internal.status, closeCache ? 'closed' : 'ready')
      assert.equal(closeInternal.mock.callCount(), closeCache ? 1 : 0)
      assert.equal(disposed[Symbol.asyncDispose](), disposed.close())
    })
  }

  test('unsupported commands and ended connections reject factory setup', async t => {
    mockDriver(t)
    const probe = t.mock.method(Redis.prototype, 'call', async () => [null])
    await assert.rejects(createValkeyCache({ prefix: 'probe' }), { code: 'MEMORIA_STORAGE_ERROR', message: /HSETEX/ })
    probe.mock.restore()
    t.mock.method(Redis.prototype, 'connect', async function (this: Redis): Promise<void> {
      this.emit('end')
    })
    await assert.rejects(createValkeyCache({ prefix: 'ended' }), {
      code: 'MEMORIA_STORAGE_ERROR',
      message: /ended before it was ready/
    })
  })

  for (const cluster of [false, true]) {
    test(`capability-probe ACL restrictions reject setup and release connections (cluster: ${cluster})`, async t => {
      const driver = mockDriver(t, 2)
      const cause = Object.assign(new Error('NOPERM command probe denied'), { name: 'ReplyError' })
      const probe = t.mock.method(Redis.prototype, 'call', async function (this: Redis): Promise<unknown> {
        // A single denied primary must reject the entire cluster setup.
        if (!cluster || this === driver.nodes[1]) {
          throw cause
        }
        return [{}]
      })
      const disconnect = t.mock.method(cluster ? Cluster.prototype : Redis.prototype, 'disconnect')
      await assert.rejects(
        createValkeyCache({
          prefix: 'restricted',
          tracking: 'pubsub',
          ...(cluster ? { nodes: [{ host: 'localhost', port: 7001 }] } : {})
        }),
        { code: 'MEMORIA_STORAGE_ERROR', cause }
      )
      assert.deepEqual(
        probe.mock.calls.map(call => call.arguments),
        Array.from({ length: cluster ? 2 : 1 }, () => ['COMMAND', 'INFO', 'HSETEX'])
      )
      assert.equal(disconnect.mock.callCount(), 1)
      assert.equal(disconnect.mock.calls[0].this, cluster ? driver.clusters[0] : driver.clients[0])
      assert.equal(driver.subscribers.length, 0)
    })
  }

  test('a cache can retry connection setup and rejects operations before readiness and after close', async t => {
    mockDriver(t)
    const store = new ValkeyCache({ prefix: 'retry' })
    await assert.rejects(store.get('a'), { code: 'MEMORIA_NOT_CONNECTED' })
    const cause = new Error('temporary probe failure')
    t.mock.method(
      Redis.prototype,
      'call',
      async (): Promise<never> => {
        throw cause
      },
      { times: 1 }
    )
    await assert.rejects(store.connect(), { code: 'MEMORIA_STORAGE_ERROR', cause })
    const connecting = store.connect()
    assert.equal(store.connect(), connecting)
    await connecting
    await store.connect()
    await store.close()
    await assert.rejects(store.connect(), { code: 'MEMORIA_CLOSED' })
    await assert.rejects(store.get('a'), { code: 'MEMORIA_CLOSED' })
    assert.throws(() => store.onClose(() => {}), { code: 'MEMORIA_CLOSED' })
  })

  test('closing during subscription setup prevents late readiness', async t => {
    mockDriver(t)
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<number>()
    t.mock.method(Redis.prototype, 'subscribe', () => {
      started.resolve()
      return release.promise
    })
    const store = new ValkeyCache({ prefix: 'closing', tracking: 'pubsub' })
    const connecting = assert.rejects(store.connect(), { code: 'MEMORIA_CLOSED' })
    await started.promise
    const closing = store.close()
    assert.equal(store.status, 'closing')
    release.resolve(1)
    await Promise.all([connecting, closing])
    assert.equal(store.status, 'closed')
  })

  test('close listeners can unsubscribe and synchronous failures stop subsequent notifications', async t => {
    mockDriver(t)
    const store = await createValkeyCache({ prefix: 'listeners' })
    const cause = new Error('close listener failed')
    const removed = t.mock.fn()
    store.onClose(removed)()
    store.onClose((): never => {
      throw cause
    })
    const closed = t.mock.fn()
    store.onClose(closed)
    await assert.rejects(store.close(), cause)
    assert.equal(removed.mock.callCount(), 0)
    assert.equal(closed.mock.callCount(), 0)
  })

  test('cluster refresh invalidates internal copies when primaries leave and ignores stale refreshes after close', async t => {
    const driver = mockDriver(t, 2)
    driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 1))
    const store = await createValkeyCache({ prefix: 'cache', nodes: [{ host: 'localhost', port: 7001 }] })
    const cache = store
    const disconnect = t.mock.method(driver.subscribers[1], 'disconnect')
    driver.nodes.pop()
    driver.clusters[0].emit('refresh')
    await setImmediate()
    assert.equal(disconnect.mock.callCount(), 1)
    await store.close()
    driver.clusters[0].emit('refresh')
    await cache.close()
  })

  test('cluster reconciliation failures warn and late readiness cannot reactivate a removed primary', async t => {
    const driver = mockDriver(t, 1)
    const store = await createValkeyCache({ prefix: 'refresh', nodes: [{ host: 'localhost', port: 7001 }] })
    t.after(() => store.close())
    const cause = new Error('duplicate subscription failed')
    const extra = new Redis({ lazyConnect: true })
    t.mock.method(extra, 'duplicate', (): never => {
      throw cause
    })
    const warn = t.mock.method(process, 'emitWarning', (): void => {})
    driver.nodes.push(extra)
    driver.clusters[0].emit('refresh')
    await setImmediate()
    assert.equal(warn.mock.calls[0].arguments[0], cause)
  })

  test('a removed primary ignores an outstanding subscription acknowledgment', async t => {
    const driver = mockDriver(t, 1)
    const store = await createValkeyCache({
      prefix: 'removed',
      nodes: [{ host: 'localhost', port: 7001 }],
      tracking: 'pubsub'
    })
    t.after(() => store.close())
    const warn = t.mock.method(process, 'emitWarning', (): void => {})
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<number>()
    t.mock.method(Redis.prototype, 'subscribe', () => {
      started.resolve()
      return release.promise
    })
    driver.nodes.push(new Redis({ lazyConnect: true }))
    driver.clusters[0].emit('refresh')
    await started.promise
    driver.nodes.pop()
    driver.clusters[0].emit('refresh')
    release.resolve(1)
    await setImmediate()
    assert.ok(
      warn.mock.calls.some(
        call =>
          call.arguments[0] instanceof Error &&
          'code' in call.arguments[0] &&
          call.arguments[0].code === 'MEMORIA_STORAGE_ERROR'
      )
    )
    await store.close()
  })

  test('connection cleanup failures warn without replacing the setup failure', async t => {
    mockDriver(t)
    const setup = new Error('capability probe failed')
    const cleanup = new Error('socket cleanup failed')
    t.mock.method(Redis.prototype, 'call', async (): Promise<never> => {
      throw setup
    })
    t.mock.method(Redis.prototype, 'disconnect', (): never => {
      throw cleanup
    })
    const warn = t.mock.method(process, 'emitWarning', (): void => {})
    await assert.rejects(createValkeyCache({ prefix: 'cleanup' }), { code: 'MEMORIA_STORAGE_ERROR', cause: setup })
    assert.equal(warn.mock.calls[0].arguments[0], cleanup)
  })

  test('server setup failure respects explicit Valkey cache ownership', async t => {
    mockDriver(t)
    const borrowed = await createValkeyCache({ prefix: 'borrowed' })
    const cause = new Error('server listener registration failed')
    t.mock.method(process, 'on', (): never => {
      throw cause
    })
    await assert.rejects(createWorkerServer({ name: 'borrowed', cache: borrowed }), {
      code: 'MEMORIA_INITIALIZATION_FAILED',
      cause
    })
    assert.equal(borrowed.status, 'ready')
    const owned = await createValkeyCache({ prefix: 'owned' })
    await assert.rejects(createWorkerServer({ name: 'owned', cache: owned, closeCache: true }), {
      code: 'MEMORIA_INITIALIZATION_FAILED',
      cause
    })
    await owned.close()
    assert.equal(owned.status, 'closed')
    await borrowed.close()
  })
})

describe('internal-cache', () => {
  test('discovery hides implicit copies and respects supplied memory caches', async t => {
    mockDriver(t)
    await using supplied = new MemoryCache<Entry>({ name: 'supplied' })
    const before = await supplied.listCaches()
    await using implicit = await createValkeyCache({ prefix: 'implicit' })
    await using borrowed = await createValkeyCache({ prefix: 'borrowed', cache: supplied })
    await implicit.get('missing')
    await borrowed.get('missing')
    assert.ok(before.some(cache => cache.id === supplied.id))
    assert.deepEqual(await supplied.listCaches(), before)
  })

  test('slow internal fills do not serialize unrelated reads or survive invalidation', async t => {
    const driver = mockDriver(t)
    const internal = new MemoryCache<Entry<number>>()
    const cache = await createValkeyCache<number>({ prefix: 'cache', cache: internal, closeCache: true })
    t.after(() => cache.close())
    driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 1))
    driver.entries.set('cache:v2:entry::{b}', storedEntry('b', 2))
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const set = internal.set.bind(internal)
    t.mock.method(
      internal,
      'set',
      async (...args: Parameters<typeof internal.set>) => {
        started.resolve()
        await release.promise
        return set(...args)
      },
      { times: 1 }
    )

    const pending = cache.get('a')
    await started.promise
    try {
      const unrelated = await cache.get('b')
      assert.equal(unrelated?.value, 2)
      driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 3))
      driver.subscribers[0].emit('messageBuffer', Buffer.from('__redis__:invalidate'), [
        Buffer.from('cache:v2:entry::{a}')
      ])
      const updated = await cache.get('a')
      assert.equal(updated?.value, 3)
    } finally {
      release.resolve()
    }

    await pending
    await setImmediate()
    const updated = await cache.get('a')
    assert.equal(updated?.value, 3)
  })

  test('an internal cache read completing after invalidation cannot return the old copy', async t => {
    const driver = mockDriver(t)
    const internal = new MemoryCache<Entry<number>>()
    const cache = await createValkeyCache<number>({ prefix: 'cache', cache: internal, closeCache: true })
    t.after(() => cache.close())
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, storedEntry('a', 1))
    await cache.get('a')
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const get = internal.get.bind(internal)
    t.mock.method(
      internal,
      'get',
      async (...args: Parameters<typeof internal.get>) => {
        const entry = await get(...args)
        started.resolve()
        await release.promise
        return entry
      },
      { times: 1 }
    )
    const pending = cache.get('a')
    await started.promise
    driver.entries.set(key, storedEntry('a', 2))
    driver.subscribers[0].emit('messageBuffer', Buffer.from('__redis__:invalidate'), [Buffer.from(key)])
    release.resolve()
    const updated = await pending
    assert.equal(updated?.value, 2)
  })

  test('shutdown waits for background invalidations before closing the internal cache', async t => {
    const driver = mockDriver(t)
    const internal = new MemoryCache<Entry<number>>()
    const cache = await createValkeyCache<number>({ prefix: 'cache', cache: internal, closeCache: true })
    t.after(() => cache.close())
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, storedEntry('a', 1))
    await cache.get('a')
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const remove = internal.delete.bind(internal)
    t.mock.method(
      internal,
      'delete',
      async (id: string) => {
        started.resolve()
        await release.promise
        return remove(id)
      },
      { times: 1 }
    )
    driver.subscribers[0].emit('messageBuffer', Buffer.from('__redis__:invalidate'), [Buffer.from(key)])
    await started.promise
    const closing = cache.close()
    await setImmediate()
    assert.equal(internal.status, 'ready')
    release.resolve()
    await closing
    assert.equal(internal.status, 'closed')
  })

  test('a worker cache can be composed as the internal cache', async t => {
    const driver = mockDriver(t)
    const server = await createWorkerServer<Entry<number>>({ name: 'internal' })
    const { port1, port2 } = new MessageChannel()
    process.emit('workerMessage', { type: Protocol.CONNECT, name: 'internal', port: port2 }, 0)
    const internal = await createWorkerCache<Entry<number>>({ messagePort: port1 })
    const store = await createValkeyCache<number>({ prefix: 'cache', cache: internal })
    t.after(async () => {
      await store.close()
      await internal.close()
      await server.close()
    })
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, storedEntry('a', 1))
    const first = await store.get('a')
    assert.equal(first?.value, 1)
    driver.entries.set(key, storedEntry('a', 2))
    driver.subscribers[0].emit('close')
    const updated = await store.get('a')
    assert.equal(updated?.value, 2)
    await store.close()
    assert.deepEqual(await internal.list(), [])
    assert.equal(internal.status, 'ready')
  })

  for (const closeCache of [undefined, false, true]) {
    test(`a supplied cache follows server ownership rules (closeCache: ${closeCache})`, async t => {
      const driver = mockDriver(t)
      const internal = new MemoryCache<Entry<number>>()
      t.after(() => internal.close())
      const unrelated: Entry<number> = {
        id: 'unrelated',
        value: 9,
        tags: [],
        parentIds: [],
        createdAt: 0,
        updatedAt: 0,
        staleAt: null,
        expiresAt: null
      }
      await internal.set('unrelated', unrelated)
      const store = await createValkeyCache<number>({ prefix: 'cache', cache: internal, closeCache })
      t.after(() => store.close())
      const key = 'cache:v2:entry::{a}'
      driver.entries.set(key, storedEntry('a', 1))
      const first = await store.get('a')
      const internalIds = await internal.list()
      assert.equal(first?.value, 1)
      assert.equal(internalIds.length, 2)

      // Reconnection invalidates this instance's copies, not unrelated cache data.
      driver.entries.set(key, storedEntry('a', 2))
      driver.subscribers[0].emit('close')
      const updated = await store.get('a')
      const retained = await internal.get('unrelated')
      assert.equal(updated?.value, 2)
      assert.deepEqual(retained?.value, unrelated)
      await store.close()
      assert.equal(internal.status, closeCache === true ? 'closed' : 'ready')
      if (closeCache !== true) {
        assert.deepEqual(await internal.list(), ['unrelated'])
      }
    })

    test(`failed setup respects internal cache ownership (closeCache: ${closeCache})`, async t => {
      mockDriver(t)
      const internal = new MemoryCache<Entry<unknown>>()
      t.after(() => internal.close())
      t.mock.method(Redis.prototype, 'call', async () => [null])
      await assert.rejects(createValkeyCache({ prefix: 'cache', cache: internal, closeCache }), {
        code: 'MEMORIA_STORAGE_ERROR'
      })
      assert.equal(internal.status, closeCache === true ? 'closed' : 'ready')
    })
  }

  test('a closed supplied cache rejects construction', async () => {
    const internal = new MemoryCache<Entry<unknown>>()
    await internal.close()
    assert.throws(() => new ValkeyCache({ prefix: 'cache', cache: internal }), { code: 'MEMORIA_CLOSED' })
  })

  test('implicit caches are owned even when closeCache is false', async t => {
    mockDriver(t)
    const close = t.mock.method(MemoryCache.prototype, 'close')
    const store = await createValkeyCache({ prefix: 'cache', closeCache: false })
    await store.close()
    assert.equal(close.mock.callCount(), 1)
  })

  test('instances sharing an internal cache keep their copies isolated', async t => {
    const driver = mockDriver(t)
    const internal = new MemoryCache<Entry<unknown>>()
    const a = await createValkeyCache({ prefix: 'a', cache: internal })
    const b = await createValkeyCache({ prefix: 'b', cache: internal })
    t.after(async () => {
      await a.close()
      await b.close()
      await internal.close()
    })
    driver.entries.set('a:v2:entry::{same}', storedEntry('same', 1))
    driver.entries.set('b:v2:entry::{same}', storedEntry('same', 2))
    const first = await a.get('same')
    const second = await b.get('same')
    assert.equal(first?.value, 1)
    assert.equal(second?.value, 2)
    await a.close()
    const retained = await b.get('same')
    const internalIds = await internal.list()
    assert.equal(retained?.value, 2)
    assert.equal(internalIds.length, 1)
  })

  test('an invalidation after a backend read prevents its pending internal fill', async t => {
    const driver = mockDriver(t)
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, storedEntry('a', 1))
    let invalidate = true
    const store = await createValkeyCache({
      prefix: 'cache',
      serializer: serialize,
      deserializer: bytes => {
        if (invalidate) {
          invalidate = false
          // Arrive while the backend read is completing.
          queueMicrotask(() =>
            queueMicrotask(() => {
              driver.subscribers[0].emit('messageBuffer', Buffer.from('__redis__:invalidate'), [Buffer.from(key)])
            }))
        }
        return deserialize(bytes)
      }
    })
    const cache = store
    t.after(() => cache.close())
    const first = await cache.get('a')
    assert.equal(first?.value, 1)
    driver.entries.set(key, storedEntry('a', 2))
    const updated = await cache.get('a')
    assert.equal(updated?.value, 2)
  })

  test('entries expiring during deserialization are not retained internally', async t => {
    const driver = mockDriver(t)
    t.mock.timers.enable({ apis: ['Date'], now: 1000 })
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, { ...storedEntry('a', 1), expiresAt: 1001 })
    const store = await createValkeyCache({
      prefix: 'cache',
      serializer: serialize,
      deserializer: bytes => {
        t.mock.timers.tick(2)
        return deserialize(bytes)
      }
    })
    const cache = store
    t.after(() => cache.close())
    assert.equal(await cache.get('a'), undefined)
  })

  test('a clock advance between internal and outer deadline checks discards the old copy', async t => {
    const driver = mockDriver(t)
    t.mock.timers.enable({ apis: ['Date'], now: 1000 })
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, { ...storedEntry('a', 1), expiresAt: 1010 })
    const store = await createValkeyCache({ prefix: 'cache', tracking: 'pubsub' })
    const cache = store
    t.after(() => cache.close())
    const first = await cache.get('a')
    assert.equal(first?.value, 1)
    driver.entries.set(key, storedEntry('a', 2))
    let calls = 0
    t.mock.method(Date, 'now', () => (++calls === 1 ? 1000 : 2000))
    const updated = await cache.get('a')
    assert.equal(updated?.value, 2)
  })

  test('internal-cache failures other than capacity errors reject the read with their cause', async t => {
    const driver = mockDriver(t)
    driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 1))
    const store = await createValkeyCache({ prefix: 'cache' })
    const cache = store
    t.after(() => cache.close())
    const cause = new Error('internal cache failed')
    t.mock.method(MemoryCache.prototype, 'set', async () => {
      throw cause
    })
    await assert.rejects(cache.get('a'), { code: 'MEMORIA_STORAGE_ERROR', cause })
  })
})

describe('optional-dependency', () => {
  test('msgpack5 is loaded only during connection setup without a custom codec', async t => {
    mockDriver(t)
    const cause = new Error('default codec unavailable')
    let imports = 0
    const hook = registerHooks({
      resolve (specifier, context, next) {
        if (specifier === 'msgpack5') {
          imports++
          throw cause
        }
        return next(specifier, context)
      }
    })
    t.after(() => hook.deregister())
    const custom = new ValkeyCache({ prefix: 'custom', serializer: serialize, deserializer: deserialize })
    const standard = new ValkeyCache({ prefix: 'standard' })
    assert.equal(imports, 0)
    await custom.connect()
    assert.equal(imports, 0)
    await assert.rejects(standard.connect(), { code: 'MEMORIA_STORAGE_ERROR', cause })
    assert.equal(imports, 1)
    await custom.close()
    await standard.close()
  })

  for (const [code, expected] of [
    ['ERR_MODULE_NOT_FOUND', 'MEMORIA_MISSING_DEPENDENCY'],
    ['ERR_DLOPEN_FAILED', 'MEMORIA_STORAGE_ERROR']
  ]) {
    test(`driver load error ${code} is reported as ${expected}`, async t => {
      const cause = Object.assign(new Error('driver unavailable'), { code })
      const hook = registerHooks({
        resolve (specifier, context, next) {
          if (specifier === 'iovalkey') {
            throw cause
          }
          return next(specifier, context)
        }
      })
      t.after(() => hook.deregister())
      await assert.rejects(createValkeyCache({ prefix: 'optional' }), { code: expected, cause })
    })
  }
})

describe('public-api', () => {
  test('the cache factory is public', () => {
    assert.equal(typeof createValkeyCache, 'function')
  })

  test('the default codec reads MessagePack plain data and supported built-in types', async t => {
    const driver = mockDriver(t)
    const value = {
      plain: { name: 'Ada' },
      map: new Map([['a', 1]]),
      bytes: Buffer.from('hello'),
      date: new Date(1000)
    }
    driver.entries.set('codec:v2:entry::{a}', storedEntry('a', value))
    const cache = await createValkeyCache({ prefix: 'codec' })
    t.after(() => cache.close())
    const entry = await cache.get('a')
    assert.deepEqual(entry?.value, value)
  })

  test('the default codec rejects unsupported values and bigint metadata', async t => {
    mockDriver(t)
    const cache = await createValkeyCache({ prefix: 'codec' })
    t.after(() => cache.close())

    for (const value of [123n, undefined, [undefined]]) {
      await assert.rejects(cache.set('a', value), { code: 'MEMORIA_SERIALIZATION_FAILED' })
    }
    await assert.rejects(cache.set('a', 1, { metadata: 123n }), { code: 'MEMORIA_SERIALIZATION_FAILED' })
  })
})

describe('cache API validation', () => {
  test('custom codec options must both be functions', () => {
    for (const options of [
      { serializer: serialize },
      { deserializer: deserialize },
      { serializer: {} as never, deserializer: deserialize },
      { serializer: serialize, deserializer: {} as never }
    ]) {
      assert.throws(() => new ValkeyCache({ prefix: 'codec', ...options }), { code: 'MEMORIA_INVALID_OPTIONS' })
    }
  })

  test('listing and iterator bounds reject before contacting storage', async t => {
    mockDriver(t)
    const cache = await createValkeyCache({ prefix: 'bounds' })
    t.after(() => cache.close())
    for (const options of [{ offset: -1 }, { limit: -1 }, { limit: 0.5 }]) {
      await assert.rejects(cache.listByTags(['tag'], options), { code: 'MEMORIA_INVALID_OPTIONS' })
      await assert.rejects(cache.children('parent', options), { code: 'MEMORIA_INVALID_OPTIONS' })
    }
    for (const options of [{ batchSize: 0 }, { offset: -1 }]) {
      await assert.rejects(cache.listIterator(options).next(), { code: 'MEMORIA_INVALID_OPTIONS' })
    }
  })
})

describe('subscriptions', () => {
  test('Valkey close listener rejections emit a fatal unhandled error', async () => {
    const source = new URL('../src/index.ts', import.meta.url).href
    const driver = new URL('./driver.ts', import.meta.url).href
    const script = `
      import { mock } from 'node:test'
      import { createValkeyCache } from ${JSON.stringify(source)}
      import { mockDriver } from ${JSON.stringify(driver)}
      mockDriver({ mock })
      const cache = await createValkeyCache({ prefix: 'cache', tracking: 'pubsub' })
      cache.onClose(async () => { throw new Error('fatal-valkey-listener') })
      await cache.close()
    `
    await assert.rejects(promisify(execFile)(process.execPath, ['--input-type=module', '-e', script]), (
      error
    ): boolean => {
      assert.ok(error instanceof Error)
      assert.equal(Reflect.get(error, 'code'), 1)
      assert.match(Reflect.get(error, 'stderr'), /Unhandled 'error' event/)
      assert.match(Reflect.get(error, 'stderr'), /fatal-valkey-listener/)
      return true
    })
  })

  test('native invalidations discard internal values only for matching entry keys', async t => {
    const driver = mockDriver(t)
    const key = 'cache:v2:entry::{user:🍐}'
    driver.entries.set(key, storedEntry('user:🍐', 1))
    const store = await createValkeyCache({ prefix: 'cache', tracking: 'native' })
    const cache = store
    t.after(() => cache.close())
    const first = await cache.get('user:🍐')
    assert.equal(first?.value, 1)
    driver.entries.set(key, storedEntry('user:🍐', 2))
    const socket = driver.subscribers[0]
    socket.emit(
      'messageBuffer',
      Buffer.from('__redis__:invalidate'),
      ['other:v2:entry::{a}', 'cache:v2:entry:children::{a}', 'cache:v2:entry::{}', 'cache:v2:entry::{bad::id}'].map(
        key => Buffer.from(key)
      )
    )
    const unchanged = await cache.get('user:🍐')
    assert.equal(unchanged?.value, 1)
    socket.emit('messageBuffer', Buffer.from('__redis__:invalidate'), [Buffer.from(key)])
    const updated = await cache.get('user:🍐')
    assert.equal(updated?.value, 2)
    driver.entries.set(key, storedEntry('user:🍐', 3))
    socket.emit('messageBuffer', Buffer.from('__redis__:invalidate'), null)
    const reset = await cache.get('user:🍐')
    assert.equal(reset?.value, 3)
  })

  test('classic publications validate payloads and invalidate internal copies without an external subscription', async t => {
    const driver = mockDriver(t)
    const store = await createValkeyCache({ prefix: 'cache', tracking: 'pubsub' })
    const cache = store
    t.after(() => cache.close())
    assert.equal('subscribe' in store, false)
    driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 1))
    const first = await cache.get('a')
    assert.equal(first?.value, 1)
    driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 2))
    const socket = driver.subscribers[0]
    const channel = Buffer.from('cache:v2:events')
    for (const payload of [null, [Buffer.from('x')], Buffer.from('invalid'), Buffer.from('{}')]) {
      socket.emit('messageBuffer', channel, payload)
    }
    const unchanged = await cache.get('a')
    assert.equal(unchanged?.value, 1)
    socket.emit(
      'messageBuffer',
      channel,
      Buffer.from(
        JSON.stringify({
          sender: 'peer',
          event: { type: 'create', id: 'a', source: 'client' }
        })
      )
    )
    const updated = await cache.get('a')
    assert.equal(updated?.value, 2)
  })

  test('subscription recovery invalidates cached values without a private hook', async t => {
    const driver = mockDriver(t)
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, storedEntry('a', 1))
    const store = await createValkeyCache({ prefix: 'cache', tracking: 'pubsub' })
    const cache = store
    t.after(() => cache.close())
    const first = await cache.get('a')
    assert.equal(first?.value, 1)
    driver.entries.set(key, storedEntry('a', 2))
    const socket = driver.subscribers[0]
    socket.emit('close')
    socket.emit('ready')
    await setImmediate()
    const updated = await cache.get('a')
    assert.equal(updated?.value, 2)
  })

  test('subscriber retry delays are bounded even when the primary has no retry policy', async t => {
    const driver = mockDriver(t)
    const store = await createValkeyCache({ prefix: 'retry', tracking: 'pubsub' })
    t.after(() => store.close())
    const retry = driver.subscribers[0].options.retryStrategy
    assert.ok(retry)
    assert.equal(retry(3), 150)
    assert.equal(retry(100), 2000)
  })

  for (const tracking of ['native', 'auto'] as const) {
    test(`${tracking} tracking propagates transport errors instead of falling back`, async t => {
      mockDriver(t)
      const cause = new Error('tracking connection failed')
      t.mock.method(Redis.prototype, 'call', async (command: string, ...args: unknown[]): Promise<unknown> => {
        if (command === 'COMMAND') return [{}]
        if (args[0] === 'TRACKING') throw cause
        return 1
      })
      await assert.rejects(createValkeyCache({ prefix: 'tracking-error', tracking }), {
        code: 'MEMORIA_STORAGE_ERROR',
        cause
      })
    })
  }

  test('shutdown retains one disconnect error and still closes the command connection', async t => {
    const driver = mockDriver(t)
    const store = await createValkeyCache({ prefix: 'one-failure' })
    const failure = new Error('subscriber cleanup failed')
    t.mock.method(driver.subscribers[0], 'disconnect', (): never => {
      throw failure
    })
    const disconnected = t.mock.method(driver.clients[0], 'disconnect')
    await assert.rejects(store.close(), { code: 'MEMORIA_CLOSE_FAILED', cause: failure })
    assert.equal(disconnected.mock.callCount(), 1)
  })

  test('denied invalidation channels disable tracking before falling back', async t => {
    mockDriver(t)
    const denied = Object.assign(new Error('NOPERM'), { name: 'ReplyError' })
    const commands = t.mock.method(Redis.prototype, 'call', async (command: string): Promise<unknown> =>
      command === 'COMMAND' ? [{}] : 1)
    const channels = t.mock.method(Redis.prototype, 'subscribe', async (channel: string): Promise<number> => {
      if (channel === '__redis__:invalidate') throw denied
      return 1
    })
    const store = await createValkeyCache({ prefix: 'cache' })
    t.after(() => store.close())
    assert.ok(commands.mock.calls.some(call => call.arguments.join(' ') === 'CLIENT TRACKING OFF'))
    assert.equal(channels.mock.calls.at(-1)?.arguments[0], 'cache:v2:events')
  })

  for (const message of [
    'NOPERM this user has no permissions to run the client command',
    "ERR unknown command 'CLIENT', with args beginning with: 'ID'",
    "ERR Unknown subcommand 'ID'. Try CLIENT HELP.",
    "ERR Unknown subcommand 'TRACKING'. Try CLIENT HELP.",
    "ERR Unknown subcommand or wrong number of arguments for 'TRACKING'. Try CLIENT HELP."
  ]) {
    test(`auto tracking falls back for a recognized reply: ${message}`, async t => {
      mockDriver(t)
      const cause = Object.assign(new Error(message), { name: 'ReplyError' })
      t.mock.method(Redis.prototype, 'call', async (command: string): Promise<unknown> => {
        if (command === 'COMMAND') {
          return [{}]
        }
        throw cause
      })
      const channels = t.mock.method(Redis.prototype, 'subscribe', async (): Promise<number> => 1)
      const store = await createValkeyCache({ prefix: 'fallback' })
      t.after(() => store.close())
      assert.deepEqual(
        channels.mock.calls.map(call => call.arguments[0]),
        ['fallback:v2:events']
      )
    })
  }

  for (const cause of [
    Object.assign(new Error('ERR unexpected tracking failure'), { name: 'ReplyError' }),
    Object.assign(new Error('LOADING the dataset is loading'), { name: 'ReplyError' }),
    Object.assign(new Error("ERR unknown command 'OTHER'"), { name: 'ReplyError' }),
    new Error('NOPERM not a server reply'),
    'tracking failed'
  ]) {
    test(`auto tracking propagates an unrecognized setup failure: ${cause}`, async t => {
      mockDriver(t)
      t.mock.method(Redis.prototype, 'call', async (command: string): Promise<unknown> => {
        if (command === 'COMMAND') {
          return [{}]
        }
        throw cause
      })
      const channels = t.mock.method(Redis.prototype, 'subscribe')
      await assert.rejects(createValkeyCache({ prefix: 'unexpected' }), { code: 'MEMORIA_STORAGE_ERROR', cause })
      assert.equal(channels.mock.callCount(), 0)
    })
  }

  test('native tracking rejects even a recognized compatibility reply', async t => {
    mockDriver(t)
    const cause = Object.assign(new Error('NOPERM'), { name: 'ReplyError' })
    t.mock.method(Redis.prototype, 'call', async (command: string): Promise<unknown> => {
      if (command === 'COMMAND') {
        return [{}]
      }
      throw cause
    })
    await assert.rejects(createValkeyCache({ prefix: 'required', tracking: 'native' }), {
      code: 'MEMORIA_STORAGE_ERROR',
      cause
    })
  })

  test('an unexpected invalidation subscription reply disables tracking but does not fall back', async t => {
    mockDriver(t)
    const cause = Object.assign(new Error('ERR unexpected subscription failure'), { name: 'ReplyError' })
    const commands = t.mock.method(Redis.prototype, 'call', async (command: string): Promise<unknown> =>
      command === 'COMMAND' ? [{}] : 1)
    const channels = t.mock.method(Redis.prototype, 'subscribe', async (): Promise<never> => {
      throw cause
    })
    await assert.rejects(createValkeyCache({ prefix: 'unexpected-channel' }), {
      code: 'MEMORIA_STORAGE_ERROR',
      cause
    })
    assert.ok(commands.mock.calls.some(call => call.arguments.join(' ') === 'CLIENT TRACKING OFF'))
    assert.deepEqual(
      channels.mock.calls.map(call => call.arguments[0]),
      ['__redis__:invalidate']
    )
  })

  test('a tracking cleanup reply error rejects setup instead of allowing fallback', async t => {
    mockDriver(t)
    const denied = Object.assign(new Error('NOPERM channel access denied'), { name: 'ReplyError' })
    const cause = Object.assign(new Error('NOPERM tracking cleanup denied'), { name: 'ReplyError' })
    t.mock.method(Redis.prototype, 'call', async (command: string, ...args: unknown[]): Promise<unknown> => {
      if (command === 'COMMAND') {
        return [{}]
      }
      if (args[1] === 'OFF') {
        throw cause
      }
      return 1
    })
    const channels = t.mock.method(Redis.prototype, 'subscribe', async (): Promise<never> => {
      throw denied
    })
    await assert.rejects(createValkeyCache({ prefix: 'cleanup-error' }), {
      code: 'MEMORIA_STORAGE_ERROR',
      message: 'Native tracking could not be disabled.',
      cause
    })
    assert.deepEqual(
      channels.mock.calls.map(call => call.arguments[0]),
      ['__redis__:invalidate']
    )
  })

  test('native tracking failures and mixed primary support reject setup', async t => {
    const driver = mockDriver(t, 2)
    let tracking = 0
    t.mock.method(Redis.prototype, 'call', async (command: string, ...args: unknown[]): Promise<unknown> => {
      if (command === 'COMMAND') return [{}]
      if (args[0] === 'TRACKING' && ++tracking === 2) {
        throw Object.assign(new Error('NOPERM'), { name: 'ReplyError' })
      }
      return 1
    })
    await assert.rejects(createValkeyCache({ prefix: 'cache', nodes: [{ host: 'localhost', port: 7001 }] }), {
      code: 'MEMORIA_STORAGE_ERROR',
      message: /differs between nodes/
    })
    assert.equal(driver.subscribers.length, 2)
  })

  test('shutdown attempts every connection and retains all disconnect errors', async t => {
    const driver = mockDriver(t, 2)
    const store = await createValkeyCache({ prefix: 'cache', nodes: [{ host: 'localhost', port: 7001 }] })
    const failures = [new Error('first'), new Error('second')]
    driver.subscribers.forEach((socket, index) => {
      t.mock.method(socket, 'disconnect', (): never => {
        throw failures[index]
      })
    })
    const closing = store.close()
    assert.equal(store.close(), closing)
    await assert.rejects(closing, error => {
      assert.ok(error instanceof Error && 'code' in error)
      assert.equal(error.code, 'MEMORIA_CLOSE_FAILED')
      assert.ok(error.cause instanceof Error && error.cause.cause instanceof AggregateError)
      assert.deepEqual(error.cause.cause.errors, failures)
      return true
    })
    assert.equal(store.status, 'closed')
  })
})
