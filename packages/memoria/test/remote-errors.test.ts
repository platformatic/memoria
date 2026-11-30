import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import { Cache, Provider, Server } from '../src/index.ts'
import { Protocol } from '../src/shared.ts'
import { attachPort } from './ports.ts'

interface Host {
  server: Server
  provider: Provider
}

async function host (t: TestContext): Promise<Host> {
  const provider = new Provider()
  const server = new Server({ provider })
  await server.start()
  t.after(() => server.close())
  t.after(() => provider.close())
  return { server, provider }
}

test('the requesting cache receives the provider error code', async t => {
  await host(t)
  const cache = new Cache({ messagePort: attachPort() })
  t.after(() => cache.close())
  await cache.connect()
  await assert.rejects(cache['request']('unknown'), { code: 'MEMORIA_UNKNOWN_MESSAGE' })
})

test('a request without a source receives a correlated error reply', async t => {
  await host(t)
  const port = attachPort()
  t.after(() => port.close())
  await once(port, 'message')
  port.postMessage({ type: Protocol.GET, id: 7, key: 'a' })
  const [reply] = await once(port, 'message')
  assert.deepEqual([reply.id, reply.type, reply.code], [7, Protocol.ERROR, 'MEMORIA_INVALID_OPTIONS'])
})

test('an unreadable request closes only the offending port', async t => {
  const { server } = await host(t)
  const port = attachPort()
  t.after((): void => port.close())
  await once(port, 'message')
  t.mock.method(
    server as unknown as Record<'deserialize', Server['deserialize']>,
    'deserialize',
    (): never => {
      throw new Error('invalid frame')
    },
    { times: 1 }
  )
  port.postMessage('invalid frame')
  await once(port, 'close')
  assert.equal(server.status, 'ready')
  const other = new Cache({ messagePort: attachPort() })
  t.after((): Promise<void> => other.close())
  await other.connect()
  assert.equal(await other.get('a'), undefined)
})

test('an uncloneable error cause disconnects the caller instead of hanging', async t => {
  const { provider } = await host(t)
  t.mock.method(provider as unknown as Record<'handle', Provider['handle']>, 'handle', (): never => {
    throw new Error('failed', { cause: () => {} })
  })
  const cache = new Cache({ messagePort: attachPort() })
  t.after(() => cache.close())
  await cache.connect()
  await assert.rejects(cache.get('key'), { code: 'MEMORIA_DISCONNECTED' })
})

test('client deserialization errors reject outstanding requests', async t => {
  await host(t)
  const cache = new Cache({ messagePort: attachPort() })
  t.after(() => cache.close())
  await cache.connect()
  const cause = new Error('invalid reply')
  t.mock.method(cache as unknown as Record<'deserialize', Cache['deserialize']>, 'deserialize', (): never => {
    throw cause
  })
  await assert.rejects(cache.get('key'), { code: 'MEMORIA_SERIALIZATION_FAILED', cause })
})

test('a port closed before ready rejects connect without notifying close listeners', async t => {
  const { port1, port2 } = new MessageChannel()
  const cache = new Cache({ messagePort: port1 })
  t.after(() => cache.close())
  const closed = t.mock.fn()
  cache.onClose(closed)

  port2.close()
  await assert.rejects(cache.connect(), { code: 'MEMORIA_CONNECT_FAILED' })
  assert.equal(cache.status, 'initializing')
  assert.equal(closed.mock.callCount(), 0)
})

test('a peer that sends only an error code still produces a usable Error', async t => {
  const { port1, port2 } = new MessageChannel()
  const cache = new Cache({ messagePort: port1 })
  t.after(() => cache.close())
  t.after(() => port2.close())
  port2.postMessage({ type: Protocol.READY })
  await cache.connect()
  port2.once('message', msg => port2.postMessage({ type: Protocol.ERROR, id: msg.id, code: 'CUSTOM_ERROR' }))
  await assert.rejects(cache.get('a'), { code: 'CUSTOM_ERROR', message: 'The remote cache request failed.' })
})

test('removed close listeners do not receive notifications', async t => {
  const { server } = await host(t)
  const cache = new Cache({ messagePort: attachPort() })
  t.after((): Promise<void> => cache.close())
  await cache.connect()
  const removed = t.mock.fn()
  const remove = cache.onClose(removed)
  remove()
  const done = Promise.withResolvers<void>()
  cache.onClose((): void => done.resolve())
  const timer = setTimeout(() => done.reject(new Error('missing disconnect')), 2000)
  t.after(() => clearTimeout(timer))
  await server.close()
  await done.promise
  assert.equal(removed.mock.callCount(), 0)
})
