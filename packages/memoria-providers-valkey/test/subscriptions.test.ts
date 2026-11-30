import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import { ValkeyProvider } from '../src/index.ts'
import type { ValkeyEvent } from '../src/protocol.ts'

class TestProvider extends ValkeyProvider {
  readonly events: ValkeyEvent[]

  constructor (prefix: string, tracking: 'auto' | 'native' | 'pubsub') {
    super({ prefix, tracking })
    this.events = []
  }

  protected override receive (event: ValkeyEvent): void {
    this.events.push(event)
    super.receive(event)
  }
}

// Control the order of socket events without reconfiguring or shutting down a shared primary.
function primary (t: TestContext) {
  const node = new Redis({ lazyConnect: true })
  const socket = new Redis({ lazyConnect: true })
  t.mock.method(node, 'duplicate', () => socket)
  t.mock.method(socket, 'connect', async () => {
    socket.emit('ready')
  })
  t.mock.method(socket, 'disconnect', () => {
    socket.emit('end')
  })
  t.mock.method(socket, 'call', async () => 1)
  t.mock.method(socket, 'subscribe', async () => 1)
  return { node, socket }
}

test('shutdown attempts every primary after a subscriber disconnect fails', async t => {
  const first = primary(t)
  const second = primary(t)
  const provider = new TestProvider('test', 'pubsub')
  await provider['syncSubscriptions']([first.node, second.node])

  const failure = new Error('first disconnect failed')
  t.mock.method(first.socket, 'disconnect', () => {
    throw failure
  })
  const disconnect = t.mock.method(second.socket, 'disconnect')
  await assert.rejects(provider.close(), { code: 'MEMORIA_CLOSE_FAILED', cause: failure })
  assert.equal(disconnect.mock.callCount(), 1)
})

test('shutdown retains failures from more than one subscriber', async (t): Promise<void> => {
  const first = primary(t)
  const second = primary(t)
  const provider = new TestProvider('test', 'pubsub')
  await provider['syncSubscriptions']([first.node, second.node])

  const firstFailure = new Error('first disconnect failed')
  const secondFailure = new Error('second disconnect failed')
  t.mock.method(first.socket, 'disconnect', (): never => {
    throw firstFailure
  })
  t.mock.method(second.socket, 'disconnect', (): never => {
    throw secondFailure
  })
  await assert.rejects(provider.close(), (error): boolean => {
    assert.ok(error instanceof Error && 'code' in error)
    assert.equal(error.code, 'MEMORIA_CLOSE_FAILED')
    assert.ok(error.cause instanceof AggregateError)
    assert.deepEqual(error.cause.errors, [firstFailure, secondFailure])
    return true
  })
})

test('a subscriber has a capped retry delay when its primary disables retries', async (t): Promise<void> => {
  const { node } = primary(t)
  node.options.retryStrategy = undefined
  const duplicate = t.mock.method(node, 'duplicate')
  const provider = new TestProvider('test', 'pubsub')
  t.after((): Promise<void> => provider.close())
  await provider['syncSubscriptions']([node])

  const retry = duplicate.mock.calls[0].arguments[0]?.retryStrategy
  assert.ok(retry)
  assert.equal(retry(3), 150)
  assert.equal(retry(100), 2000)
})

test('a native flush invalidation drops the entire local copy', async t => {
  const { node, socket } = primary(t)
  const provider = new TestProvider('test', 'native')
  const { events } = provider
  t.after((): Promise<void> => provider.close())
  await provider['syncSubscriptions']([node])
  events.length = 0
  socket.emit('messageBuffer', Buffer.from('__redis__:invalidate'), null)
  assert.deepEqual(events, [{ type: 'invalidate', id: null }])
})

test('native invalidations recognize only well-formed entry keys in their own namespace', async t => {
  const { node, socket } = primary(t)
  const provider = new TestProvider('cache', 'native')
  const { events } = provider
  t.after((): Promise<void> => provider.close())
  await provider['syncSubscriptions']([node])
  events.length = 0

  const keys = [
    'other:v2:entry::{a}',
    'cache:v2:entry:children::{a}',
    'cache:v2:entry::{}',
    'cache:v2:entry::{bad::id}',
    'cache:v2:entry::{user:🍐}'
  ]
  socket.emit(
    'messageBuffer',
    Buffer.from('__redis__:invalidate'),
    keys.map(key => Buffer.from(key))
  )
  assert.deepEqual(events, [{ type: 'invalidate', id: 'user:🍐' }])
})

test('a late subscribe acknowledgment cannot reactivate a departed node', async t => {
  const { node, socket } = primary(t)
  const ack = Promise.withResolvers<number>()
  t.mock.method(socket, 'subscribe', () => ack.promise)
  const provider = new TestProvider('test', 'pubsub')
  t.after((): Promise<void> => provider.close())
  const connecting = assert.rejects(provider['syncSubscriptions']([node]), { code: 'MEMORIA_STORAGE_ERROR' })
  await provider['syncSubscriptions']([])
  ack.resolve(1)
  await connecting
  await setImmediate()
  assert.deepEqual(provider.events, [{ type: 'invalidate', id: null }])
})

test('a denied invalidation channel disables tracking before falling back to pub/sub', async t => {
  const { node, socket } = primary(t)
  const denied = Object.assign(new Error('NOPERM'), { name: 'ReplyError' })
  const commands = t.mock.method(socket, 'call', async () => 1)
  const channels = t.mock.method(socket, 'subscribe', async (name: string) => {
    if (name === '__redis__:invalidate') {
      throw denied
    }
    return 1
  })
  const provider = new TestProvider('test', 'auto')
  t.after((): Promise<void> => provider.close())
  await provider['syncSubscriptions']([node])
  assert.deepEqual(commands.mock.calls.at(-1)?.arguments, ['CLIENT', 'TRACKING', 'OFF'])
  assert.deepEqual(channels.mock.calls.at(-1)?.arguments, ['test:v2:events'])
})

test('mixed native tracking support across primaries rejects initialization', async t => {
  const first = primary(t)
  const second = primary(t)
  const provider = new TestProvider('test', 'auto')
  t.after((): Promise<void> => provider.close())
  await provider['syncSubscriptions']([first.node])
  t.mock.method(second.socket, 'call', async () => {
    throw Object.assign(new Error('NOPERM'), { name: 'ReplyError' })
  })
  await assert.rejects(provider['syncSubscriptions']([first.node, second.node]), {
    code: 'MEMORIA_STORAGE_ERROR',
    message: /differs between nodes/
  })
})
