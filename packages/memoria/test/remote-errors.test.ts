import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import { MemoryProvider, Server, createWorkerCache } from '../src/index.ts'
import { Protocol } from '../src/shared.ts'
import { attachPort } from './ports.ts'

interface Host {
  server: Server
  provider: MemoryProvider
}

async function host (t: TestContext): Promise<Host> {
  const provider = new MemoryProvider()
  const server = new Server({ provider })
  t.after(() => server.close())
  t.after(() => provider.close())
  return { server, provider }
}

test('the requesting cache receives the provider error code', async t => {
  await host(t)
  const port = attachPort()
  t.after(() => port.close())
  await once(port, 'message')
  port.postMessage({ type: 'unknown', source: 'client', id: 1 })
  const [reply] = await once(port, 'message')
  assert.equal(reply.code, 'MEMORIA_UNKNOWN_MESSAGE')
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
  port.postMessage(null)
  await once(port, 'close')
  assert.equal(server.status, 'ready')
  const other = await createWorkerCache({ messagePort: attachPort() })
  t.after((): Promise<void> => other.close())
  assert.equal(await other.get('a'), undefined)
})

test('an uncloneable error cause disconnects the caller instead of hanging', async t => {
  const { provider } = await host(t)
  t.mock.method(provider, 'dispatch', async (): Promise<never> => {
    throw new Error('failed', { cause: () => {} })
  })
  const cache = await createWorkerCache({ messagePort: attachPort() })
  t.after(() => cache.close())
  await assert.rejects(cache.get('key'), { code: 'MEMORIA_DISCONNECTED' })
})

test('malformed server frames reject outstanding requests', async t => {
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  port2.postMessage({ type: Protocol.READY })
  const cache = await createWorkerCache({ messagePort: port1 })
  t.after(() => cache.close())
  port2.once('message', () => port2.postMessage(null))
  await assert.rejects(cache.get('key'), { code: 'MEMORIA_SERIALIZATION_FAILED' })
})

test('a port closed before ready rejects the factory without exposing a cache', async () => {
  const { port1, port2 } = new MessageChannel()
  port2.close()
  await assert.rejects(createWorkerCache({ messagePort: port1 }), { code: 'MEMORIA_CONNECT_FAILED' })
})

test('a peer that sends only an error code still produces a usable Error', async t => {
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  port2.postMessage({ type: Protocol.READY })
  const cache = await createWorkerCache({ messagePort: port1 })
  t.after(() => cache.close())
  port2.once('message', msg => port2.postMessage({ type: Protocol.ERROR, id: msg.id, code: 'CUSTOM_ERROR' }))
  await assert.rejects(cache.get('a'), { code: 'CUSTOM_ERROR', message: 'The remote cache request failed.' })
})

test('removed close listeners do not receive notifications', async t => {
  const { server } = await host(t)
  const cache = await createWorkerCache({ messagePort: attachPort() })
  t.after((): Promise<void> => cache.close())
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
