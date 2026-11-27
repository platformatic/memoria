import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import {
  Cache,
  Provider,
  Server,
  kAttach,
  kIterate,
  kOnClose,
  kOnMessage,
  type CacheConnection,
  type CacheOptions,
  type IteratorOptions,
  type Request
} from '../src/index.ts'
import { Protocol } from '../src/protocol.ts'

test('invalid options identify the offending option and retain the error code', async () => {
  const examples: [CacheOptions, RegExp][] = [
    [{ provider: new Provider(), threadId: 1 }, /provider, threadId cannot be used together/],
    [{ threadId: 1, ttl: 100 }, /ttl cannot be used with threadId/],
    [{ name: 'responses' }, /name requires threadId/],
    [{ requestTimeout: 1 }, /requestTimeout requires threadId or messagePort/],
    [{ threadId: -1 }, /threadId must be a non-negative safe integer/]
  ]
  for (const [options, message] of examples) {
    assert.throws(() => new Cache(options), { code: 'MEMORIA_INVALID_OPTIONS', message })
  }
  await assert.rejects(new Cache({ ttl: -1 }).initialize(), {
    code: 'MEMORIA_INVALID_OPTIONS',
    message: /ttl must be a non-negative safe integer/
  })
})

test('subclasses can observe attachment, iteration, incoming messages and disconnection', async t => {
  const calls: string[] = []
  class CustomServer extends Server {
    override [kAttach] (raw: unknown) {
      calls.push('attach')
      super[kAttach](raw)
    }
  }

  class CustomCache extends Cache {
    override [kIterate]<O extends IteratorOptions> (type: string, payload: Omit<Request, 'type'>, options?: O) {
      calls.push('iterate')
      return super[kIterate](type, payload, options)
    }

    override [kOnMessage] (connection: CacheConnection, raw: unknown) {
      calls.push('message')
      super[kOnMessage](connection, raw)
    }

    override [kOnClose] (connection: CacheConnection) {
      calls.push('close')
      super[kOnClose](connection)
    }
  }

  const provider = new Provider()
  const server = new CustomServer({ provider })
  await provider.initialize()
  await server.initialize()
  t.after(() => provider.close())
  t.after(() => server.close())

  const cache = new CustomCache({ messagePort: server.connect() })
  await cache.initialize()
  t.after(() => cache.close())
  assert.deepEqual(await Array.fromAsync(cache.listIterator()), [])
  const disconnected = Promise.withResolvers<Error>()
  cache.onDisconnect(disconnected.resolve)

  // The idle cache does not keep the thread alive while waiting for the close event.
  const timer = setTimeout(() => disconnected.reject(new Error('missing disconnect')), 2000)
  t.after(() => clearTimeout(timer))
  await server.close()
  await disconnected.promise
  assert.deepEqual(calls, ['attach', 'message', 'iterate', 'message', 'close'])
})

test('a late response cannot settle the next request', async t => {
  const { port1, port2 } = new MessageChannel()
  const cache = new Cache({ messagePort: port1, requestTimeout: 50 })
  t.after(() => cache.close())
  t.after(() => port2.close())
  port2.postMessage({ type: Protocol.READY })
  await cache.initialize()

  const first = once(port2, 'message')
  const timedOut = assert.rejects(cache.get('first'), { code: 'MEMORIA_TIMEOUT' })
  const [old] = await first
  await timedOut

  port2.once('message', request => {
    port2.postMessage({ type: Protocol.RESPONSE, id: old.id, result: 'late' })
    port2.postMessage({ type: Protocol.RESPONSE, id: request.id, result: 'current' })
  })
  assert.equal(await cache.get('second'), 'current')
})
