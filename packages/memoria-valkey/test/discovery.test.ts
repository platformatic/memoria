import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Cluster, Redis } from 'iovalkey'
import { listValkeyCaches, pruneEmptyValkeyCaches } from '../src/index.ts'
import { mockDriver } from './driver.ts'

test('pruning repairs concurrent writes and ignores prefixes removed by peers', async t => {
  mockDriver(t)
  t.mock.method(Redis.prototype, 'smembers', async () => ['writer', 'peer'])
  t.mock.method(Redis.prototype, 'srem', async (_: string, prefix: string) => Number(prefix === 'writer'))
  const sizes = [0, 0, 1]
  t.mock.method(Redis.prototype, 'hlen', async () => sizes.shift())
  const restore = t.mock.method(Redis.prototype, 'sadd', async () => 1)
  assert.deepEqual(await pruneEmptyValkeyCaches(), [])
  assert.deepEqual(restore.mock.calls[0].arguments, ['memoria:v2:caches', 'writer'])
})

test('failed discovery disconnects without retrying', async t => {
  const driver = mockDriver(t)
  const cause = new Error('Unavailable')
  t.mock.method(Cluster.prototype, 'smembers', async () => { throw cause })
  const disconnect = t.mock.method(Cluster.prototype, 'disconnect', () => {})
  await assert.rejects(listValkeyCaches({ nodes: ['localhost'], cluster: { redisOptions: {} } }), {
    code: 'MEMORIA_STORAGE_ERROR', cause
  })
  assert.equal(driver.clusters[0].options.clusterRetryStrategy?.(1), null)
  assert.equal(disconnect.mock.callCount(), 1)
})
