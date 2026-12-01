import { Cluster } from 'iovalkey'
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test, type TestContext } from 'node:test'
import { createCache, type CacheAPI, type ProviderAPI } from '@platformatic/memoria'
import { createValkeyProvider } from '../src/index.ts'

interface ClusterPair {
  writer: CacheAPI<number>
  reader: CacheAPI<number>
  provider: ProviderAPI<number>
  client: Cluster
  prefix: string
}

async function clusterPair (t: TestContext, tracking: 'native' | 'pubsub' = 'native'): Promise<ClusterPair> {
  const url = new URL(process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001')
  const nodes = [{ host: url.hostname, port: Number(url.port) }]
  const options = {
    prefix: `cluster-test:${randomUUID()}`,
    nodes,
    tracking,
    cluster: { redisOptions: { connectionName: 'memoria-cluster-test' } }
  }
  const client = new Cluster(nodes, { lazyConnect: true })
  await client.connect()
  const provider = await createValkeyProvider<number>(options)
  const other = await createValkeyProvider<number>(options)
  const writer = createCache({ provider, ownsProvider: true })
  const reader = createCache({ provider: other, ownsProvider: true })
  t.after(async () => {
    try {
      await writer.close()
      await reader.close()
      for (const node of client.nodes('master')) {
        const keys = await node.keys(`${options.prefix}:v2:*`)
        await Promise.all(keys.map(key => node.del(key)))
      }
    } finally {
      client.disconnect()
    }
  })
  return { writer, reader, provider, client, prefix: options.prefix }
}

test('closing a cluster provider drains an accepted write through publication', { timeout: 15000 }, async t => {
  const { writer, reader, provider } = await clusterPair(t)
  const stored = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  const published = Promise.withResolvers<void>()
  reader.subscribe(event => {
    if (event.id === 'during-close') published.resolve()
  })
  const original = Cluster.prototype.publish
  t.mock.method(
    Cluster.prototype,
    'publish',
    async function (this: Cluster, ...args: Parameters<Cluster['publish']>) {
      const result = await original.apply(this, args)
      stored.resolve()
      await release.promise
      return result
    },
    { times: 1 }
  )
  const pending = writer.set('during-close', 1)
  await stored.promise
  const closing = provider.close()
  try {
    await assert.rejects(writer.get('other'), { code: 'MEMORIA_CLOSED' })
  } finally {
    release.resolve()
  }
  await Promise.all([pending, closing, published.promise])
  assert.equal((await reader.get('during-close'))?.value, 1)
})

test('a superseded cluster write cannot replace a newer local copy', { timeout: 15000 }, async t => {
  const { writer } = await clusterPair(t, 'pubsub')
  await writer.set('key', 0)
  const stored = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  const original = Cluster.prototype.pipeline
  t.mock.method(
    Cluster.prototype,
    'pipeline',
    function (this: Cluster) {
      const pipeline = original.call(this)
      const exec = pipeline.exec.bind(pipeline)
      t.mock.method(pipeline, 'exec', async () => {
        const result = await exec()
        stored.resolve()
        await release.promise
        return result
      })
      return pipeline
    },
    { times: 1 }
  )
  const older = writer.set('key', 1)
  await stored.promise
  try {
    await writer.set('key', 2)
    assert.equal((await writer.get('key'))?.value, 2)
  } finally {
    release.resolve()
    await older
  }
  assert.equal((await writer.get('key'))?.value, 2)
})

test('cluster pagination reads values across independent key slots', { timeout: 15000 }, async t => {
  const { writer, reader } = await clusterPair(t)
  await writer.set('root', 0, { ttl: 60000 })
  for (let i = 0; i < 12; i++) {
    await writer.set(String(i), i, { parentIds: ['root'], tags: ['values', `tag:${i}`] })
  }
  const page = await Array.fromAsync(
    reader.listByTagsIterator(['values'], {
      batchSize: 3,
      offset: 2,
      withValues: true
    })
  )
  assert.equal(page.length, 10)
  assert.equal(new Set(page.map(entry => entry.value)).size, 10)
  await writer.updateValidity('root', Date.now() + 30000)
  await writer.delete('root')
  assert.deepEqual(await reader.list(), [])
})

test('cluster orphan cleanup routes each grouped HDEL to its own index key', { timeout: 15000 }, async t => {
  const { writer, reader, client, prefix } = await clusterPair(t)
  await writer.set('live', 42, { tags: ['first', 'second'] })
  for (const tag of ['first', 'second']) {
    await client.hset(`${prefix}:v2:tag::${tag}`, 'orphan:1', 0, 'orphan:2', 0)
  }
  assert.deepEqual(await reader.listByTags([['first', 'second']]), ['live'])
  for (const tag of ['first', 'second']) {
    assert.equal(await client.hexists(`${prefix}:v2:tag::${tag}`, 'orphan:1'), 0)
    assert.equal(await client.hexists(`${prefix}:v2:tag::${tag}`, 'orphan:2'), 0)
  }
})
