import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import {
  Cache,
  type CacheEvent,
  type Entry,
  type Storage,
  type StorageEvent,
  type StorageGetOptions,
  type StorageListOptions,
  type StorageListener,
  type TagFilter
} from '../src/index.ts'

class SharedData {
  entries: Map<string, Entry<number>>
  subscribers: Set<TestStorage>

  constructor () {
    this.entries = new Map()
    this.subscribers = new Set()
  }
}

class TestStorage implements Storage<number> {
  data: SharedData
  initialized: boolean
  listener?: StorageListener
  reads: number
  fail: boolean

  constructor (data: SharedData) {
    this.data = data
    this.initialized = false
    this.reads = 0
    this.fail = false
  }

  subscribe (listener: StorageListener) {
    this.listener = listener
  }

  async initialize () {
    assert.ok(this.listener)
    this.data.subscribers.add(this)
    this.initialized = true
  }

  async close () {
    this.data.subscribers.delete(this)
    this.initialized = false
  }

  async get (id: string, options?: StorageGetOptions) {
    if (this.fail) {
      throw new Error('unavailable')
    }
    if (options?.withValue) {
      this.reads++
    }
    return structuredClone(this.data.entries.get(id))
  }

  async set (entry: Entry<number>) {
    this.data.entries.set(entry.id, structuredClone(entry))
  }

  async delete (id: string) {
    this.data.entries.delete(id)
  }

  async updateValidity (id: string, at: number | null) {
    const entry = this.data.entries.get(id)
    if (entry) {
      entry.expiresAt = at
    }
  }

  page (options: StorageListOptions, predicate: (entry: Entry<number>) => boolean) {
    return [...this.data.entries.values()]
      .filter(predicate)
      .sort((a, b) => a.updatedAt - b.updatedAt)
      .slice(options.offset, options.offset + options.limit)
      .map(e => (options.withValues ? structuredClone(e) : e.id))
  }

  async list (options: StorageListOptions) {
    return this.page(options, () => true)
  }

  async children (id: string, options: StorageListOptions) {
    return this.page(options, e => e.parentIds.includes(id))
  }

  async listByTags (tags: TagFilter, options: StorageListOptions) {
    return this.page(options, e =>
      tags.some(t => (typeof t === 'string' ? e.tags.includes(t) : t.length && t.every(v => e.tags.includes(v)))))
  }

  async publish (event: StorageEvent | CacheEvent) {
    assert.notEqual(event.type, 'expire')
    if (event.type === 'expire') {
      return
    }
    for (const other of this.data.subscribers) {
      if (other !== this) {
        other.listener!(event as StorageEvent)
      }
    }
  }
}

async function sharedCaches (t: TestContext) {
  const data = new SharedData()
  const first = new TestStorage(data)
  const second = new TestStorage(data)
  const a = new Cache({ storage: first, maxEntries: 0 })
  const b = new Cache({ storage: second, maxEntries: 1 })
  await Promise.all([a.initialize(), b.initialize()])
  t.after(() => Promise.all([a.close(), b.close()]))
  return { first, second, a, b }
}

test('peer listings include entries never read locally', async t => {
  const { a, b } = await sharedCaches(t)
  await a.set('a', 1)
  await a.set('b', 2, { parentIds: ['a'], tags: ['group'] })
  assert.deepEqual(await b.listByTags(['group']), ['b'])
  assert.deepEqual(await b.children('a'), ['b'])
  const [child] = await b.children('a', { recursive: true, withValues: true })
  assert.equal(child.value, 2)
})

test('rewriting a shared entry invalidates the cached read', async t => {
  const { a, b, second } = await sharedCaches(t)
  await a.set('b', 2)
  assert.equal((await b.get('b'))!.value, 2)
  assert.equal((await b.get('b'))!.value, 2)
  assert.equal(second.reads, 1)
  await a.set('b', 3, { parentIds: ['a'] })
  assert.equal((await b.get('b'))!.value, 3)
  assert.equal(second.reads, 2)
})

test('a storage-wide invalidation discards cached reads', async t => {
  const { a, b, first, second } = await sharedCaches(t)
  await a.set('b', 3)
  await b.get('b')
  await first.publish({ type: 'invalidate', id: null })
  assert.equal((await b.get('b'))!.value, 3)
  assert.equal(second.reads, 2)
})

test('cascade notifications retain their source without being republished', async t => {
  const { a, b } = await sharedCaches(t)
  const events: CacheEvent[] = []
  b.subscribe(e => events.push(e))
  await a.set('a', 1)
  await a.set('b', 2, { parentIds: ['a'] })
  await a.set('b', 3, { parentIds: ['a'] })
  await a.delete('a')
  assert.equal(await b.get('b'), undefined)
  assert.deepEqual(
    events.map(e => e.type),
    ['create', 'create', 'update', 'delete', 'delete']
  )
  assert.ok(events.every(e => e.source === a.id))
})

test('a failed storage read retains the underlying cause', async t => {
  const { b, second } = await sharedCaches(t)
  second.fail = true
  await assert.rejects(b.get('missing'), { code: 'MEMORIA_STORAGE_ERROR', cause: new Error('unavailable') })
})

for (const invalidation of ['update', 'global']) {
  test(`a pending read cannot restore a stale copy after ${invalidation} invalidation`, async t => {
    const { a, b, first, second } = await sharedCaches(t)
    await a.set('key', 1)
    const captured = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const get = second.get.bind(second)
    t.mock.method(second, 'get', async (id: string, options: StorageGetOptions) => {
      const snapshot = await get(id, options)
      captured.resolve()
      await release.promise
      return snapshot
    })

    const pending = b.get('key')
    await captured.promise
    if (invalidation === 'update') {
      await a.set('key', 2)
    } else {
      first.data.entries.get('key')!.value = 2
      await first.publish({ type: 'invalidate', id: null })
    }
    release.resolve()
    await pending
    assert.equal((await b.get('key'))?.value, 2)
    assert.equal(second.reads, 2)
  })
}
