import { Cluster, Redis } from 'iovalkey'
import assert from 'node:assert/strict'
import { test, describe } from 'node:test'
import { MemoryCache } from '@platformatic/memoria'
import { createValkeyCache, createValkeyServer, ValkeyCache } from '../src/index.ts'
import { setImmediate } from 'node:timers/promises'
import { mockDriver, storedEntry } from './driver.ts'
import { deserialize, serialize } from 'node:v8'
import { registerHooks } from 'node:module'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'

describe('lifecycle', () => {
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

  test('cluster refresh invalidates local copies when primaries leave and ignores stale refreshes after close', async t => {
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

  test('server setup failure cleans up a created Valkey cache but not a borrowed one', async t => {
    mockDriver(t)
    const borrowed = await createValkeyCache({ prefix: 'borrowed' })
    const cause = new Error('server listener registration failed')
    t.mock.method(process, 'on', (): never => {
      throw cause
    })
    await assert.rejects(createValkeyServer({ name: 'borrowed', cache: borrowed }), {
      code: 'MEMORIA_INITIALIZATION_FAILED',
      cause
    })
    assert.equal(borrowed.status, 'ready')
    await assert.rejects(createValkeyServer({ name: 'owned', prefix: 'owned' }), {
      code: 'MEMORIA_INITIALIZATION_FAILED',
      cause
    })
    await borrowed.close()
  })
})

describe('local-cache', () => {
  test('an invalidation queued after a backend read prevents its pending local fill', async t => {
    const driver = mockDriver(t)
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, storedEntry('a', 1))
    let first = true
    const store = await createValkeyCache({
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
    const cache = store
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
    const store = await createValkeyCache({
      prefix: 'cache',
      serializer: {
        serialize,
        deserialize: bytes => {
          t.mock.timers.tick(2)
          return deserialize(bytes)
        }
      }
    })
    const cache = store
    t.after(() => cache.close())
    assert.equal(await cache.get('a'), undefined)
  })

  test('a clock advance between local and outer deadline checks discards the old copy', async t => {
    const driver = mockDriver(t)
    t.mock.timers.enable({ apis: ['Date'], now: 1000 })
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, { ...storedEntry('a', 1), expiresAt: 1010 })
    const store = await createValkeyCache({ prefix: 'cache', tracking: 'pubsub' })
    const cache = store
    t.after(() => cache.close())
    assert.equal((await cache.get('a'))?.value, 1)
    driver.entries.set(key, storedEntry('a', 2))
    let calls = 0
    t.mock.method(Date, 'now', () => (++calls === 1 ? 1000 : 2000))
    assert.equal((await cache.get('a'))?.value, 2)
  })

  test('local-cache failures other than capacity errors reject the read with their cause', async t => {
    const driver = mockDriver(t)
    driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 1))
    const store = await createValkeyCache({ prefix: 'cache' })
    const cache = store
    t.after(() => cache.close())
    const cause = new Error('local cache failed')
    t.mock.method(MemoryCache.prototype, 'set', async () => {
      throw cause
    })
    await assert.rejects(cache.get('a'), { code: 'MEMORIA_STORAGE_ERROR', cause })
  })
})

describe('optional-dependency', () => {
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
  test('cache and server factories are public', () => {
    assert.equal(typeof createValkeyCache, 'function')
    assert.equal(typeof createValkeyServer, 'function')
  })
})

describe('cache API validation and server cleanup', () => {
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

  test('server initialization retains both startup and cleanup errors', async t => {
    mockDriver(t)
    const startup = new Error('listener failed')
    const cleanup = new Error('cache cleanup failed')
    const close = ValkeyCache.prototype.close
    t.mock.method(ValkeyCache.prototype, 'close', async function (this: ValkeyCache) {
      await close.call(this)
      throw cleanup
    })
    t.mock.method(process, 'emitWarning', () => {})
    t.mock.method(
      process,
      'on',
      () => {
        throw startup
      },
      { times: 1 }
    )
    await assert.rejects(createValkeyServer({ name: 'failure', prefix: 'failure' }), error => {
      assert.equal(Reflect.get(error as Error, 'code'), 'MEMORIA_INITIALIZATION_FAILED')
      assert.ok(error instanceof Error && error.cause instanceof AggregateError)
      assert.equal(error.cause.errors[0].cause, startup)
      assert.equal(error.cause.errors[1], cleanup)
      return true
    })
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

  test('native invalidations discard local values only for matching entry keys', async t => {
    const driver = mockDriver(t)
    const key = 'cache:v2:entry::{user:🍐}'
    driver.entries.set(key, storedEntry('user:🍐', 1))
    const store = await createValkeyCache({ prefix: 'cache', tracking: 'native' })
    const cache = store
    t.after(() => cache.close())
    assert.equal((await cache.get('user:🍐'))?.value, 1)
    driver.entries.set(key, storedEntry('user:🍐', 2))
    const socket = driver.subscribers[0]
    socket.emit(
      'messageBuffer',
      Buffer.from('__redis__:invalidate'),
      ['other:v2:entry::{a}', 'cache:v2:entry:children::{a}', 'cache:v2:entry::{}', 'cache:v2:entry::{bad::id}'].map(
        key => Buffer.from(key)
      )
    )
    assert.equal((await cache.get('user:🍐'))?.value, 1)
    socket.emit('messageBuffer', Buffer.from('__redis__:invalidate'), [Buffer.from(key)])
    assert.equal((await cache.get('user:🍐'))?.value, 2)
    driver.entries.set(key, storedEntry('user:🍐', 3))
    socket.emit('messageBuffer', Buffer.from('__redis__:invalidate'), null)
    assert.equal((await cache.get('user:🍐'))?.value, 3)
  })

  test('classic publications validate payloads and invalidate local copies without an external subscription', async t => {
    const driver = mockDriver(t)
    const store = await createValkeyCache({ prefix: 'cache', tracking: 'pubsub' })
    const cache = store
    t.after(() => cache.close())
    assert.equal('subscribe' in store, false)
    driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 1))
    assert.equal((await cache.get('a'))?.value, 1)
    driver.entries.set('cache:v2:entry::{a}', storedEntry('a', 2))
    const socket = driver.subscribers[0]
    const channel = Buffer.from('cache:v2:events')
    for (const payload of [null, [Buffer.from('x')], Buffer.from('invalid'), Buffer.from('{}')]) {
      socket.emit('messageBuffer', channel, payload)
    }
    assert.equal((await cache.get('a'))?.value, 1)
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
    assert.equal((await cache.get('a'))?.value, 2)
  })

  test('subscription recovery invalidates cached values without a private hook', async t => {
    const driver = mockDriver(t)
    const key = 'cache:v2:entry::{a}'
    driver.entries.set(key, storedEntry('a', 1))
    const store = await createValkeyCache({ prefix: 'cache', tracking: 'pubsub' })
    const cache = store
    t.after(() => cache.close())
    assert.equal((await cache.get('a'))?.value, 1)
    driver.entries.set(key, storedEntry('a', 2))
    const socket = driver.subscribers[0]
    socket.emit('close')
    socket.emit('ready')
    await setImmediate()
    assert.equal((await cache.get('a'))?.value, 2)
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
