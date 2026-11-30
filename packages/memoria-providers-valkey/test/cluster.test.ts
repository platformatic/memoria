import { Cluster } from 'iovalkey'
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test, type TestContext } from 'node:test'
import { Cache } from '@platformatic/memoria'
import { ValkeyProvider } from '../src/index.ts'

const endpoint = process.env.MEMORIA_TEST_CLUSTER ?? 'redis://127.0.0.1:7001'

interface ClusterPair {
  writer: Cache<number>
  reader: Cache<number>
  client: Cluster
  writerProvider: ClusterProvider
}

class ClusterProvider extends ValkeyProvider<number> {
  client?: Cluster

  protected override async createClient (): Promise<Cluster> {
    const client = await super.createClient()
    assert.ok(client instanceof Cluster)
    this.client = client
    return client
  }

  override execPipeline (pipeline: ReturnType<Cluster['pipeline']>): Promise<void> {
    return super.execPipeline(pipeline)
  }
}

async function clusterPair (t: TestContext, tracking: 'native' | 'pubsub' = 'native'): Promise<ClusterPair> {
  const url = new URL(endpoint)
  const options = {
    prefix: `test:${randomUUID()}`,
    nodes: [{ host: url.hostname, port: Number(url.port) }],
    cluster: { clusterRetryStrategy: (): null => null },
    tracking
  }
  const writerProvider = new ClusterProvider(options)
  const readerProvider = new ValkeyProvider<number>(options)
  const writer = new Cache({ provider: writerProvider })
  const reader = new Cache({ provider: readerProvider })
  t.after(async (): Promise<void> => {
    try {
      await Promise.all([reader.close(), writer.close()])
    } finally {
      await Promise.all([readerProvider.close(), writerProvider.close()])
    }
  })

  assert.equal(writerProvider.status, 'initializing')
  await assert.rejects(writer.get('before-connect'), { code: 'MEMORIA_NOT_INITIALIZED' })
  await Promise.all([writerProvider.connect(), readerProvider.connect()])
  assert.equal(writerProvider.status, 'ready')

  const { client } = writerProvider
  assert.ok(client)
  return { writer, reader, client, writerProvider }
}

test('closing Valkey waits for an accepted write to publish', { timeout: 15000 }, async (t): Promise<void> => {
  const { writer, reader, writerProvider } = await clusterPair(t)
  const stored = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  const published = Promise.withResolvers<void>()
  reader.subscribe((event): void => {
    if (event.type === 'create' && event.id === 'during-close') {
      published.resolve()
    }
  })

  const execPipeline = writerProvider.execPipeline.bind(writerProvider)
  t.mock.method(writerProvider, 'execPipeline', async (pipeline: ReturnType<Cluster['pipeline']>): Promise<void> => {
    await execPipeline(pipeline)
    stored.resolve()
    await release.promise
  })

  const write = writer.set('during-close', 1)
  await stored.promise
  const closing = writerProvider.close()
  try {
    await assert.rejects(writer.get('during-close'), { code: 'MEMORIA_CLOSED' })
  } finally {
    release.resolve()
  }
  await Promise.all([write, closing, published.promise])
  assert.equal((await reader.get('during-close'))?.value, 1)
})

test('a superseded Valkey write cannot evict a newer local copy', { timeout: 15000 }, async (t): Promise<void> => {
  const { writer, writerProvider } = await clusterPair(t, 'pubsub')
  await writer.set('key', 0)
  const entry = (await writer.get('key'))!
  const stored = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  const execPipeline = writerProvider.execPipeline.bind(writerProvider)
  t.mock.method(
    writerProvider,
    'execPipeline',
    async (pipeline: ReturnType<Cluster['pipeline']>): Promise<void> => {
      await execPipeline(pipeline)
      stored.resolve()
      await release.promise
    },
    { times: 1 }
  )

  const older = writerProvider['write']({ ...entry, value: 1 })
  await stored.promise
  try {
    await writerProvider['write']({ ...entry, value: 2 })
    assert.equal(writerProvider['readLocalEntry']('key')?.value, 2)
  } finally {
    release.resolve()
    await older
  }
  assert.equal(writerProvider['readLocalEntry']('key')?.value, 2)
})

test('refreshing the slot map preserves the cluster subscription', { timeout: 15000 }, async t => {
  const { writer, reader, client } = await clusterPair(t)
  await new Promise<void>((resolve, reject): void =>
    client.refreshSlotsCache((error): void => (error ? reject(error) : resolve())))
  const seen = Promise.withResolvers<string>()
  writer.subscribe(event => seen.resolve(event.source))
  await reader.set('after-refresh', 1, { ttl: 60000 })
  assert.equal(await seen.promise, reader.id)
})

test('refresh warns on reconciliation failure and ignores an old client', { timeout: 15000 }, async (
  t
): Promise<void> => {
  const { client, writerProvider } = await clusterPair(t)
  const cause = new Error('subscription refresh failed')
  const sync = t.mock.method(
    writerProvider as unknown as Record<'syncSubscriptions', ValkeyProvider['syncSubscriptions']>,
    'syncSubscriptions',
    async (): Promise<never> => {
      throw cause
    }
  )
  const warn = t.mock.method(process, 'emitWarning', (): void => {})

  await writerProvider['onClusterRefresh'](client)
  assert.deepEqual(
    warn.mock.calls.map((call): unknown => call.arguments[0]),
    [cause]
  )
  await writerProvider.close()
  await writerProvider['onClusterRefresh'](client)
  assert.equal(sync.mock.callCount(), 1)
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
