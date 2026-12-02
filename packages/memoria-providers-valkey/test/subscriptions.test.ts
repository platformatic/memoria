import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { promisify } from 'node:util'
import { Redis } from 'iovalkey'
import { createCache } from '@platformatic/memoria'
import { createValkeyProvider } from '../src/index.ts'
import { mockDriver, storedEntry } from './driver.ts'

test('Valkey close listener rejections emit a fatal unhandled error', async () => {
  const source = new URL('../src/index.ts', import.meta.url).href
  const driver = new URL('./driver.ts', import.meta.url).href
  const script = `
      import { mock } from 'node:test'
      import { createValkeyProvider } from ${JSON.stringify(source)}
      import { mockDriver } from ${JSON.stringify(driver)}
      mockDriver({ mock })
      const provider = await createValkeyProvider({ prefix: 'cache', tracking: 'pubsub' })
      provider.onClose(async () => { throw new Error('fatal-valkey-listener') })
      await provider.close()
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
  const provider = await createValkeyProvider({ prefix: 'cache', tracking: 'native' })
  const cache = createCache({ provider, closeProvider: true })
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
  const provider = await createValkeyProvider({ prefix: 'cache', tracking: 'pubsub' })
  const cache = createCache({ provider, closeProvider: true })
  t.after(() => cache.close())
  assert.equal('subscribe' in provider, false)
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
  const provider = await createValkeyProvider({ prefix: 'cache', tracking: 'pubsub' })
  const cache = createCache({ provider, closeProvider: true })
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
  const provider = await createValkeyProvider({ prefix: 'retry', tracking: 'pubsub' })
  t.after(() => provider.close())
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
    await assert.rejects(createValkeyProvider({ prefix: 'tracking-error', tracking }), {
      code: 'MEMORIA_STORAGE_ERROR',
      cause
    })
  })
}

test('shutdown retains one disconnect error and still closes the command connection', async t => {
  const driver = mockDriver(t)
  const provider = await createValkeyProvider({ prefix: 'one-failure' })
  const failure = new Error('subscriber cleanup failed')
  t.mock.method(driver.subscribers[0], 'disconnect', (): never => {
    throw failure
  })
  const disconnected = t.mock.method(driver.clients[0], 'disconnect')
  await assert.rejects(provider.close(), { code: 'MEMORIA_CLOSE_FAILED', cause: failure })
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
  const provider = await createValkeyProvider({ prefix: 'cache' })
  t.after(() => provider.close())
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
    const provider = await createValkeyProvider({ prefix: 'fallback' })
    t.after(() => provider.close())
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
    await assert.rejects(createValkeyProvider({ prefix: 'unexpected' }), { code: 'MEMORIA_STORAGE_ERROR', cause })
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
  await assert.rejects(createValkeyProvider({ prefix: 'required', tracking: 'native' }), {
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
  await assert.rejects(createValkeyProvider({ prefix: 'unexpected-channel' }), {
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
  await assert.rejects(createValkeyProvider({ prefix: 'cleanup-error' }), {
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
  await assert.rejects(createValkeyProvider({ prefix: 'cache', nodes: [{ host: 'localhost', port: 7001 }] }), {
    code: 'MEMORIA_STORAGE_ERROR',
    message: /differs between nodes/
  })
  assert.equal(driver.subscribers.length, 2)
})

test('shutdown attempts every connection and retains all disconnect errors', async t => {
  const driver = mockDriver(t, 2)
  const provider = await createValkeyProvider({ prefix: 'cache', nodes: [{ host: 'localhost', port: 7001 }] })
  const failures = [new Error('first'), new Error('second')]
  driver.subscribers.forEach((socket, index) => {
    t.mock.method(socket, 'disconnect', (): never => {
      throw failures[index]
    })
  })
  const closing = provider.close()
  assert.equal(provider.close(), closing)
  await assert.rejects(closing, error => {
    assert.ok(error instanceof Error && 'code' in error)
    assert.equal(error.code, 'MEMORIA_CLOSE_FAILED')
    assert.ok(error.cause instanceof Error && error.cause.cause instanceof AggregateError)
    assert.deepEqual(error.cause.cause.errors, failures)
    return true
  })
  assert.equal(provider.status, 'closed')
})
