import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import { Cache, Provider, Server, kDeserialize, kHandle, kRequest } from '../src/index.ts'
import { Protocol } from '../src/protocol.ts'

async function host (t: TestContext) {
  const provider = new Provider()
  await provider.initialize()
  const server = new Server({ provider })
  await server.initialize()
  t.after(() => server.close())
  t.after(() => provider.close())
  return { server, provider }
}

test('the requesting cache receives the provider error code', async t => {
  const { server } = await host(t)
  const cache = new Cache({ messagePort: server.connect() })
  await cache.initialize()
  t.after(() => cache.close())
  await assert.rejects(cache[kRequest]('unknown'), { code: 'MEMORIA_UNKNOWN_MESSAGE' })
})

test('a request without a source receives a correlated error reply', async t => {
  const { server } = await host(t)
  const port = server.connect()
  t.after(() => port.close())
  await once(port, 'message')
  port.postMessage({ type: Protocol.GET, id: 7, key: 'a' })
  const [reply] = await once(port, 'message')
  assert.deepEqual([reply.id, reply.type, reply.code], [7, Protocol.ERROR, 'MEMORIA_INVALID_OPTIONS'])
})

test('an unreadable request closes only the offending port', async t => {
  const { server } = await host(t)
  const port = server.connect()
  await once(port, 'message')
  t.mock.method(server, kDeserialize, () => {
    throw new Error('invalid frame')
  })
  port.postMessage('invalid frame')
  await once(port, 'close')
  assert.equal(server.initialized, true)
})

test('an uncloneable error cause disconnects the caller instead of hanging', async t => {
  const { server, provider } = await host(t)
  t.mock.method(provider, kHandle, () => {
    throw new Error('failed', { cause: () => {} })
  })
  const cache = new Cache({ messagePort: server.connect() })
  await cache.initialize()
  t.after(() => cache.close())
  await assert.rejects(cache.get('key'), { code: 'MEMORIA_DISCONNECTED' })
})

test('client deserialization errors reject outstanding requests', async t => {
  const { server } = await host(t)
  const cache = new Cache({ messagePort: server.connect() })
  await cache.initialize()
  t.after(() => cache.close())
  const cause = new Error('invalid reply')
  t.mock.method(cache, kDeserialize, () => {
    throw cause
  })
  await assert.rejects(cache.get('key'), { code: 'MEMORIA_SERIALIZATION_FAILED', cause })
})

test('a port closed before ready fails initialization', async t => {
  const { port1, port2 } = new MessageChannel()
  const cache = new Cache({ messagePort: port1 })
  t.after(() => cache.close())
  port2.close()
  await assert.rejects(cache.initialize(), { code: 'MEMORIA_CONNECT_FAILED' })
})

test('a peer that sends only an error code still produces a usable Error', async t => {
  const { port1, port2 } = new MessageChannel()
  const cache = new Cache({ messagePort: port1 })
  t.after(() => cache.close())
  t.after(() => port2.close())
  port2.postMessage({ type: Protocol.READY })
  await cache.initialize()
  port2.once('message', msg => port2.postMessage({ type: Protocol.ERROR, id: msg.id, code: 'CUSTOM_ERROR' }))
  await assert.rejects(cache.get('a'), { code: 'CUSTOM_ERROR', message: 'CUSTOM_ERROR' })
})

test('removed disconnect listeners do not receive notifications', async t => {
  const { server } = await host(t)
  const cache = new Cache({ messagePort: server.connect() })
  await cache.initialize()
  cache.onDisconnect(() => assert.fail('listener was removed'))()
  const done = Promise.withResolvers<void>()
  cache.onDisconnect(() => done.resolve())
  const timer = setTimeout(() => done.reject(new Error('missing disconnect')), 2000)
  t.after(() => clearTimeout(timer))
  await server.close()
  await done.promise
})
