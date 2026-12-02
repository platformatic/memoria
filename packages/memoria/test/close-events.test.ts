import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { once } from 'node:events'
import { test } from 'node:test'
import { promisify } from 'node:util'
import { MessageChannel } from 'node:worker_threads'
import { Cache, MemoryProvider, Protocol, Server, WorkerProvider, createWorkerCache } from '../src/index.ts'

test('a supplied provider is closed only when closeProvider is true', async () => {
  for (const closeProvider of [false, true]) {
    const provider = new MemoryProvider()
    const cache = new Cache({ provider, closeProvider })
    await cache.close()
    assert.equal(provider.status, closeProvider ? 'closed' : 'ready')
    await provider.close()
  }
})

test('cache and providers expose lifecycle listeners but no change subscription API', async () => {
  const provider = new MemoryProvider()
  const cache = new Cache({ provider })
  const { port1, port2 } = new MessageChannel()
  const worker = new WorkerProvider({ messagePort: port1 })
  try {
    for (const target of [cache, provider, worker]) {
      assert.equal('subscribe' in target, false)
      assert.equal(typeof target.onClose, 'function')
    }
    for (const type of ['SUBSCRIBE', 'UNSUBSCRIBE', 'EVENT']) {
      assert.equal(type in Protocol, false)
    }
  } finally {
    await cache.close()
    await provider.close()
    await worker.close()
    port2.close()
  }
})

test('worker cache construction retains both initialization and cleanup failures', async t => {
  const initialization = new Error('cache initialization failed')
  const cleanup = new Error('provider cleanup failed')
  t.mock.method(WorkerProvider.prototype, 'onClose', (): never => {
    throw initialization
  })
  const original = WorkerProvider.prototype.close
  t.mock.method(WorkerProvider.prototype, 'close', async function (this: WorkerProvider): Promise<void> {
    await original.call(this)
    throw cleanup
  })
  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  port2.postMessage({ type: Protocol.READY })
  await assert.rejects(createWorkerCache({ messagePort: port1 }), (error): boolean => {
    assert.ok(error instanceof AggregateError)
    assert.equal(Reflect.get(error, 'code'), 'MEMORIA_INITIALIZATION_FAILED')
    assert.deepEqual(error.errors, [initialization, cleanup])
    return true
  })
})

test('worker mutations produce correlated responses without change notifications', async t => {
  const server = new Server()
  t.after(() => server.close())
  const { port1, port2 } = new MessageChannel()
  t.after(() => port1.close())
  process.emit('workerMessage', { type: Protocol.CONNECT, name: 'default', port: port2 }, 0)
  await once(port1, 'message')
  const types: string[] = []
  port1.on('message', (message): void => {
    types.push(message.type)
  })
  for (const [index, type] of [Protocol.SET, Protocol.GET].entries()) {
    const response = once(port1, 'message')
    port1.postMessage({ type, id: index + 1, source: 'client', key: 'a', value: 1 })
    const [message] = await response
    assert.equal(message.type, Protocol.RESPONSE)
    assert.equal(message.id, index + 1)
  }
  assert.deepEqual(types, [Protocol.RESPONSE, Protocol.RESPONSE])
})

for (const kind of ['cache', 'memory', 'worker']) {
  test(`${kind} close listener rejections are fatal rather than warnings`, async () => {
    const source = new URL('../src/index.ts', import.meta.url).href
    const script = `
      import { Cache, MemoryProvider, Server, createWorkerProvider, Protocol } from ${JSON.stringify(source)}
      import { MessageChannel } from 'node:worker_threads'
      let target
      let server
      if (${JSON.stringify(kind)} === 'worker') {
        server = new Server()
        const { port1, port2 } = new MessageChannel()
        process.emit('workerMessage', { type: Protocol.CONNECT, name: 'default', port: port2 }, 0)
        target = await createWorkerProvider({ messagePort: port1 })
      } else {
        target = ${JSON.stringify(kind)} === 'cache' ? new Cache() : new MemoryProvider()
      }
      target.onClose(async () => { throw new Error('fatal-listener-rejection') })
      await target.close()
      await server?.close()
    `
    await assert.rejects(promisify(execFile)(process.execPath, ['--input-type=module', '-e', script]), (
      error
    ): boolean => {
      assert.ok(error instanceof Error)
      assert.equal(Reflect.get(error, 'code'), 1)
      assert.match(Reflect.get(error, 'stderr'), /Unhandled 'error' event/)
      assert.match(Reflect.get(error, 'stderr'), /fatal-listener-rejection/)
      return true
    })
  })
}
