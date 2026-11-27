import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test, type TestContext } from 'node:test'
import { Cache } from '../../src/index.ts'
import { kRunCommand, ValkeyStorage } from '../../src/valkey/index.ts'
import { Cluster } from 'iovalkey'

const endpoint = process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001'

async function clusterPair (t: TestContext) {
  const url = new URL(endpoint)
  const options = {
    prefix: `test:${randomUUID()}`,
    nodes: [{ host: url.hostname, port: Number(url.port) }],
    cluster: { clusterRetryStrategy: () => null },
    tracking: 'native' as const
  }
  const storage = new ValkeyStorage(options)
  const writer = new Cache({ storage })
  const reader = new Cache({ storage: new ValkeyStorage(options) })
  t.after(() => Promise.all([reader.close(), writer.close()]))
  await Promise.all([writer.initialize(), reader.initialize()])
  return { writer, reader, storage }
}

test('refreshing the slot map preserves the cluster subscription', { timeout: 15000 }, async t => {
  const { writer, reader, storage } = await clusterPair(t)
  await storage[kRunCommand](async client => {
    assert.ok(client instanceof Cluster)
    await new Promise<void>((resolve, reject) => client.refreshSlotsCache(error => (error ? reject(error) : resolve())))
  })
  const seen = Promise.withResolvers<string>()
  writer.subscribe(event => seen.resolve(event.source))
  await reader.set('after-refresh', 1, { ttl: 60000 })
  assert.equal(await seen.promise, reader.id)
})

test('cluster pagination reads values across slots', { timeout: 15000 }, async t => {
  const { writer, reader } = await clusterPair(t)
  await writer.set('root', 0, { ttl: 60000 })
  for (let i = 0; i < 12; i++) {
    await writer.set(String(i), i, { parentIds: ['root'], tags: ['values', `tag:${i}`] })
  }
  const page = await Array.fromAsync(
    reader.listByTagsIterator(['values'], { batchSize: 3, offset: 2, withValues: true })
  )
  assert.equal(page.length, 10)
  assert.equal(new Set(page.map(entry => entry.value)).size, 10)
})

test('cluster cascades remove entries and publish the original source', { timeout: 15000 }, async t => {
  const { writer, reader } = await clusterPair(t)
  const removed = Promise.withResolvers<void>()
  reader.subscribe(event => {
    if (event.type === 'delete' && event.id === 'root' && event.source === writer.id) {
      removed.resolve()
    }
  })
  await writer.set('root', 0, { ttl: 60000 })
  await writer.set('child', 1, { parentIds: ['root'] })
  await writer.updateValidity('root', Date.now() + 30000)
  await writer.delete('root')
  await removed.promise
  assert.deepEqual(await reader.list(), [])
})
