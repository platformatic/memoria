import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { Worker } from 'node:worker_threads'
import { Provider, Server, createWorkerCache, createWorkerServer, type CacheEvent } from '../src/index.ts'

test('a server factory returns a ready server and closes its default provider once', async t => {
  const closeProvider = t.mock.method(Provider.prototype, 'close')
  const server = await createWorkerServer()
  assert.equal(server.status, 'ready')
  assert.match(server.id, /^[\da-f-]{36}$/)
  const closing = server.close()
  assert.equal(server.close(), closing)
  await closing
  assert.equal(server.status, 'closed')
  assert.equal(closeProvider.mock.callCount(), 1)
})

test('server construction rejects closed providers', async () => {
  const provider = new Provider()
  await provider.close()
  assert.throws(() => new Server({ provider }), { code: 'MEMORIA_CLOSED' })
})

for (const ownsProvider of [false, true]) {
  test(`server startup cleans up a failed listener registration (owned: ${ownsProvider})`, async t => {
    const cause = new Error('listener registration failed')
    const provider = new Provider()
    t.after(() => provider.close())
    const previous = process.listenerCount('workerMessage')
    t.mock.method(
      process,
      'on',
      (): never => {
        throw cause
      },
      { times: 1 }
    )
    await assert.rejects(createWorkerServer({ provider, ownsProvider }), {
      code: 'MEMORIA_INITIALIZATION_FAILED',
      cause
    })
    assert.equal(process.listenerCount('workerMessage'), previous)
    if (ownsProvider) await provider.close()
    assert.equal(provider.status, ownsProvider ? 'closed' : 'ready')
  })
}

test('server close wraps an owned provider failure', async t => {
  const cause = new Error('provider cleanup failed')
  t.mock.method(Provider.prototype, 'close', async (): Promise<never> => {
    throw cause
  })
  const server = new Server()
  await assert.rejects(server.close(), { code: 'MEMORIA_CLOSE_FAILED', cause })
  assert.equal(server.status, 'closed')
})

test('a server leaves a borrowed provider open', async () => {
  const provider = new Provider()
  const server = await createWorkerServer({ provider })
  await server.close()
  assert.equal(provider.status, 'ready')
  await provider.close()
})

test(
  'real worker clients share entries, events, invalidation and graceful server shutdown',
  {
    timeout: 5000
  },
  async t => {
    const worker = new Worker(new URL('./worker.ts', import.meta.url))
    t.after(() => worker.terminate())
    await once(worker, 'message')
    const options = { threadId: worker.threadId, name: 'worker' }
    const writer = await createWorkerCache<number>(options)
    const reader = await createWorkerCache<number>(options)
    t.after(() => writer.close())
    t.after(() => reader.close())
    const events: CacheEvent[] = []
    reader.subscribe(event => {
      events.push(event)
    })
    await reader.get('barrier')

    await writer.set('parent', 1)
    await writer.set('child', 2, { parentIds: ['parent'], tags: ['tag'] })
    assert.equal((await reader.get('child'))?.value, 2)
    assert.deepEqual(await reader.listByTags(['tag']), ['child'])
    await writer.delete('parent')
    await reader.get('barrier')
    assert.equal(await reader.get('child'), undefined)
    assert.ok(events.some(event => event.id === 'child' && event.type === 'delete' && event.source === writer.id))

    const disconnected = Promise.withResolvers<Error | undefined>()
    reader.onClose(disconnected.resolve)
    worker.postMessage('close')
    await once(worker, 'message')
    const error = await disconnected.promise
    assert.ok(error && 'code' in error)
    assert.equal(error.code, 'MEMORIA_DISCONNECTED')
    assert.equal(reader.status, 'closed')
  }
)

test('terminating a real hosting worker rejects an outstanding request', { timeout: 5000 }, async t => {
  const worker = new Worker(new URL('./worker.ts', import.meta.url), { workerData: 'hang' })
  t.after(() => worker.terminate())
  await once(worker, 'message')
  const cache = await createWorkerCache({ threadId: worker.threadId, name: 'worker' })
  t.after(() => cache.close())
  const waiting = once(worker, 'message')
  const pending = assert.rejects(cache.get('wait'), { code: 'MEMORIA_DISCONNECTED' })
  await waiting
  await worker.terminate()
  await pending
  await cache.close()
  assert.equal(cache.status, 'closed')
})
