import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createCache, createMemoryCache, type Cache, type CacheInfo } from '../src/index.ts'

// An interface-only value must satisfy both factory return types without class-private state.
function checkMemoryFactoryTypes (cache: Cache<number>): void {
  const memory: ReturnType<typeof createMemoryCache<number>> = cache
  const alias: ReturnType<typeof createCache<number>> = cache
  assert.equal(memory, alias)
}

test('memory factories expose required discovery methods through an interface', async () => {
  for (const create of [createMemoryCache<number>, createCache<number>]) {
    await using cache = create({ discoverable: false })
    checkMemoryFactoryTypes(cache)
    const records: CacheInfo[] = await cache.listCaches()
    const removed: string[] = await cache.pruneEmptyCaches()
    assert.deepEqual(records, [])
    assert.deepEqual(removed, [])
  }
})
