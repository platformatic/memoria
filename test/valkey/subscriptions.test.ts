import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { Redis } from 'iovalkey'
import type { StorageEvent } from '../../src/types.ts'
import { ValkeySubscriptions } from '../../src/valkey/subscriptions.ts'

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
  const subscriptions = new ValkeySubscriptions('test:', 'owner', 'pubsub', () => {})
  await subscriptions.sync([first.node, second.node])

  const failure = new Error('first disconnect failed')
  t.mock.method(first.socket, 'disconnect', () => {
    throw failure
  })
  const disconnect = t.mock.method(second.socket, 'disconnect')
  await assert.rejects(subscriptions.close(), error => error === failure)
  assert.equal(disconnect.mock.callCount(), 1)
})

test('a native flush invalidation drops the entire local copy', async t => {
  const { node, socket } = primary(t)
  const events: StorageEvent[] = []
  const subscriptions = new ValkeySubscriptions('test:', 'owner', 'native', e => events.push(e))
  t.after(() => subscriptions.close())
  await subscriptions.sync([node])
  events.length = 0
  socket.emit('messageBuffer', Buffer.from('__redis__:invalidate'), null)
  assert.deepEqual(events, [{ type: 'invalidate', id: null }])
})

test('native invalidations recognize only well-formed entry keys in their own namespace', async t => {
  const { node, socket } = primary(t)
  const events: StorageEvent[] = []
  const subscriptions = new ValkeySubscriptions('cache:v2:', 'owner', 'native', event => events.push(event))
  t.after(() => subscriptions.close())
  await subscriptions.sync([node])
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
  const events: StorageEvent[] = []
  const subscriptions = new ValkeySubscriptions('test:', 'owner', 'pubsub', e => events.push(e))
  const connecting = assert.rejects(subscriptions.sync([node]), { code: 'MEMORIA_STORAGE_ERROR' })
  await subscriptions.sync([])
  ack.resolve(1)
  await connecting
  await setImmediate()
  assert.deepEqual(events, [{ type: 'invalidate', id: null }])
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
  const subscriptions = new ValkeySubscriptions('test:', 'owner', 'auto', () => {})
  t.after(() => subscriptions.close())
  await subscriptions.sync([node])
  assert.deepEqual(commands.mock.calls.at(-1)?.arguments, ['CLIENT', 'TRACKING', 'OFF'])
  assert.deepEqual(channels.mock.calls.at(-1)?.arguments, ['test:events'])
})

test('mixed native tracking support across primaries rejects initialization', async t => {
  const first = primary(t)
  const second = primary(t)
  const subscriptions = new ValkeySubscriptions('test:', 'owner', 'auto', () => {})
  t.after(() => subscriptions.close())
  await subscriptions.sync([first.node])
  t.mock.method(second.socket, 'call', async () => {
    throw Object.assign(new Error('NOPERM'), { name: 'ReplyError' })
  })
  await assert.rejects(subscriptions.sync([first.node, second.node]), {
    code: 'MEMORIA_STORAGE_ERROR',
    message: /differs between nodes/
  })
})
