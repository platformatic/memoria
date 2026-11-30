import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import {
  Cache,
  Provider,
  Server,
  type CacheOptions,
  type Connection,
  type IteratorOptions,
  type ListItem,
  type Request
} from '../src/index.ts'
import { Protocol } from '../src/shared.ts'
import { attachPort } from './ports.ts'

test('invalid options identify the offending option and retain the error code', (): void => {
  const examples: [CacheOptions, RegExp][] = [
    [{ provider: new Provider(), threadId: 1 }, /provider, threadId cannot be used together/],
    [{ threadId: 1, ttl: 100 }, /ttl cannot be used with threadId/],
    [{ name: 'responses' }, /name option requires threadId/],
    [{ requestTimeout: 1 }, /requestTimeout requires threadId or messagePort/],
    [{ threadId: -1 }, /threadId must be a non-negative safe integer/],
    [{ ttl: -1 }, /ttl must be a non-negative safe integer/]
  ]
  for (const [options, message] of examples) {
    assert.throws(() => new Cache(options), { code: 'MEMORIA_INVALID_OPTIONS', message })
  }
})

test('subclasses can observe attachment, iteration, incoming messages and disconnection', async t => {
  const calls: string[] = []
  class CustomServer extends Server {
    protected override handleConnection (raw: unknown): void {
      calls.push('attach')
      super.handleConnection(raw)
    }
  }

  class CustomCache extends Cache {
    protected override iterate<O extends IteratorOptions> (
      type: string,
      payload: Omit<Request, 'type'>,
      options?: O
    ): AsyncIterableIterator<ListItem<unknown, O>> {
      calls.push('iterate')
      return super.iterate(type, payload, options)
    }

    protected override handleMessage (connection: Connection, raw: unknown): void {
      calls.push('message')
      super.handleMessage(connection, raw)
    }

    protected override onPortClose (connection: Connection): void {
      calls.push('close')
      super.onPortClose(connection)
    }
  }

  const provider = new Provider()
  const server = new CustomServer({ provider })
  await server.start()
  t.after(() => provider.close())
  t.after(() => server.close())

  const cache = new CustomCache({ messagePort: attachPort() })
  await cache.connect()
  t.after(() => cache.close())
  assert.deepEqual(await Array.fromAsync(cache.listIterator()), [])
  const disconnected = Promise.withResolvers<Error | undefined>()
  cache.onClose(disconnected.resolve)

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
  await cache.connect()

  const first = once(port2, 'message')
  const timedOut = assert.rejects(cache['request']<string>('test.echo', { key: 'first' }), {
    code: 'MEMORIA_TIMEOUT'
  })
  const [old] = await first
  await timedOut

  port2.once('message', request => {
    port2.postMessage({ type: Protocol.RESPONSE, id: old.id, result: 'late' })
    port2.postMessage({ type: Protocol.RESPONSE, id: request.id, result: 'current' })
  })
  assert.equal(await cache['request']<string>('test.echo', { key: 'second' }), 'current')
})
