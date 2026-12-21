import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createCache, createWorkerCache, createWorkerServer } from '../src/index.ts'
import { attachPort } from './ports.ts'

test('namespace metadata defaults apply only to set and merge plain objects shallowly', async () => {
  await using root = createCache()
  const defaults = { entity: 'user', source: 'api', details: { version: 1 } }
  const users = root.namespace('users', { metadata: defaults })

  await users.set('1', 'Ada', { metadata: { source: 'import', details: { row: 3 } } })
  assert.deepEqual(await root.getMetadata('users/1'), { entity: 'user', source: 'import', details: { row: 3 } })
  await users.set('2', 'Lin')
  assert.deepEqual(await users.getMetadata('2'), { entity: 'user', source: 'api', details: { version: 1 } })

  await users.updateMetadata('2', { verified: true })
  assert.deepEqual(await users.getMetadata('2'), { verified: true })
  await users.updateMetadata('2', undefined)
  assert.equal(await users.getMetadata('2'), undefined)
  await root.set('users/1', 'Ada')
  assert.equal(await users.getMetadata('1'), undefined)
})

test('explicit metadata replaces non-plain values and preserves null', async () => {
  await using root = createCache()
  const users = root.namespace('users', { metadata: { entity: 'user' } })
  for (const metadata of [null, false, ['admin'], new Date(0)]) {
    await users.set('1', 'Ada', { metadata })
    assert.deepEqual(await users.getMetadata('1'), metadata)
  }

  const pages = root.namespace('pages', { metadata: ['default'] })
  await pages.set('home', 'Welcome', { metadata: { public: true } })
  assert.deepEqual(await pages.getMetadata('home'), { public: true })
})

test('views expose local IDs, share the backend and preserve global dependencies', async () => {
  await using root = createCache({ ttl: 30000 })
  await using users = root.namespace<number>('users', { ttl: 60000, staleTtl: 5000 })
  const pages = users.namespace<string>('pages')
  assert.equal(users.status, 'ready')
  assert.equal(users.id, root.id)
  assert.equal(root.ref('users/1'), users.ref('1'))
  assert.ok(root.belongsTo('other'))
  assert.ok(users.belongsTo('users/1'))
  assert.ok(!users.belongsTo('pages/1'))
  assert.equal(await users.get('missing'), undefined)

  await users.set('1', 42, { tags: ['red'], metadata: 'first' })
  await pages.set('1', 'home', { parentIds: [users.ref('1')], tags: ['red'] })
  await root.set('users/2', 43, { parentIds: [pages.ref('1')], tags: ['blue', 'green'] })
  const first = await users.get('1')
  assert.ok(first)
  assert.equal(first.id, '1')
  assert.equal(first.staleAt, first.createdAt + 60000)
  assert.equal(first.expiresAt, first.createdAt + 65000)
  assert.deepEqual(first.tags, ['red'])
  assert.deepEqual(await root.get('users/1'), { ...first, id: 'users/1' })
  assert.equal(await users.getMetadata('1'), 'first')
  await users.updateMetadata('1', 'second')
  assert.equal(await root.getMetadata('users/1'), 'second')
  await users.updateValidity('1', null)

  // Traverse the other namespace but do not count it against the page limit.
  assert.deepEqual(await users.children('1'), [])
  assert.deepEqual(await Array.fromAsync(users.childrenIterator('1', { recursive: true, batchSize: 1 })), ['2'])
  assert.deepEqual(await users.list({ offset: 1 }), ['2'])
  assert.deepEqual(await users.listByTags(['red', ['blue', 'green'], []]), ['1', '2'])
  assert.deepEqual(await Array.fromAsync(users.listByTagsIterator(['red'])), ['1'])
  const items = await Array.fromAsync(users.listIterator({ withValues: true, batchSize: 1 }))
  assert.deepEqual(items.map(item => item.tags), [['red'], ['blue', 'green']])
  assert.deepEqual(items[1].parentIds, ['pages/1'])
  assert.deepEqual(await root.listByTags(['red']), ['users/1', 'pages/1'])
  const caches = await root.listCaches()
  assert.deepEqual(caches.map(cache => 'id' in cache ? cache.id : undefined), [root.id])
  await users.delete('1')
  assert.deepEqual(await pages.list(), [])
  assert.deepEqual(await root.list(), [])
  const unsubscribe = users.onClose(() => assert.fail())
  unsubscribe()
  await users.close()
  assert.equal(root.status, 'ready')
})

for (const method of ['listIterator', 'listByTagsIterator', 'childrenIterator'] as const) {
  test(`namespace ${method} converts pages and stops fetching when abandoned`, async t => {
    await using root = createCache<number>()
    const users = root.namespace('users')
    await users.set('parent', 0)
    for (let id = 1; id <= 5; id++) {
      await users.set(String(id), id, { tags: ['active'], parentIds: [users.ref('parent')] })
    }
    await root.set('pages/other', 6, { tags: ['active'], parentIds: [users.ref('parent')] })
    const pages = t.mock.method(root, method === 'childrenIterator' ? 'children' : 'listByTags')
    const offset = method === 'listIterator' ? 2 : 1
    const options = { offset, batchSize: 3, withValues: true as const }
    const iterate = () => {
      if (method === 'listByTagsIterator') {
        return users.listByTagsIterator(['active'], options)
      }
      if (method === 'childrenIterator') {
        return users.childrenIterator('parent', options)
      }
      return users.listIterator(options)
    }

    const entries = await Array.fromAsync(iterate())
    assert.deepEqual(entries.map(entry => entry.id), ['2', '3', '4', '5'])
    assert.deepEqual(entries.map(entry => entry.value), [2, 3, 4, 5])
    assert.ok(entries.every(entry => entry.parentIds[0] === 'users/parent'))
    assert.ok(entries.every(entry => entry.tags[0] === 'active'))
    assert.deepEqual(pages.mock.calls.map(call => call.arguments[1]?.offset), [offset, offset + 3])
    assert.ok(pages.mock.calls.every(call => call.arguments[1]?.limit === 3))

    // Breaking within a page must not fetch another page or keep the root open.
    pages.mock.resetCalls()
    const consumed: string[] = []
    for await (const entry of iterate()) {
      consumed.push(entry.id)
      if (entry.id === '2') {
        break
      }
    }
    assert.deepEqual(consumed, ['2'])
    assert.equal(pages.mock.callCount(), 1)
    await root.close()
    assert.equal(root.status, 'closed')
  })
}

test('namespace iterators validate pagination bounds and retain the default page size', async t => {
  await using root = createCache()
  const users = root.namespace('users')
  const pages = t.mock.method(root, 'listByTags')
  for (const options of [{ batchSize: 0 }, { batchSize: 1.5 }, { offset: -1 }, { offset: Infinity }]) {
    await assert.rejects(Array.fromAsync(users.listIterator(options)), { code: 'MEMORIA_INVALID_OPTIONS' })
    await assert.rejects(Array.fromAsync(users.listByTagsIterator(['active'], options)), { code: 'MEMORIA_INVALID_OPTIONS' })
    await assert.rejects(Array.fromAsync(users.childrenIterator('parent', options)), { code: 'MEMORIA_INVALID_OPTIONS' })
  }
  assert.equal(pages.mock.callCount(), 0)

  assert.deepEqual(await Array.fromAsync(users.listIterator()), [])
  assert.equal(pages.mock.callCount(), 1)
  assert.equal(pages.mock.calls[0].arguments[1]?.offset, 0)
  assert.equal(pages.mock.calls[0].arguments[1]?.limit, 10)
})

test('the default mapper splits at the first slash and preserves colons on either side', async () => {
  await using root = createCache()
  const users = root.namespace('users')
  await users.set('profile/42:en', 1)
  await root.set('client:users/profile/42:en', 2)
  assert.equal(users.ref('profile/42:en'), 'users/profile/42:en')
  assert.deepEqual(await users.list(), ['profile/42:en'])
  assert.deepEqual(await root.namespace('client:users').list(), ['profile/42:en'])
  assert.ok(!users.belongsTo('users:42'))
})

test('deleteByTags deletes the matching absolute ID when two keys share a local ID', async () => {
  await using root = createCache({
    namespace: {
      mapper: key => {
        const [namespace, id] = key.split(/[:/]/)
        return { namespace, id }
      }
    }
  })
  const users = root.namespace('users')
  await root.set('users:42', 1, { tags: ['remove'] })
  await users.set('42', 2, { tags: ['keep'] })
  await root.set('pages/42', 3, { tags: ['remove'] })

  await users.deleteByTags(['remove'])
  assert.deepEqual(await root.list(), ['users/42', 'pages/42'])
})

test('closing the root drains a pending namespace deletion', async () => {
  await using root = createCache()
  const users = root.namespace('users')
  await users.set('1', 1, { tags: ['active'] })
  await Promise.all([users.deleteByTags(['active']), root.close()])
})

test('namespace delegates return backend promises and validate inputs synchronously', async t => {
  await using root = createCache()
  const users = root.namespace('users')
  const pending = Promise.resolve()
  for (const method of ['set', 'delete', 'deleteByTags', 'updateValidity', 'getMetadata', 'updateMetadata'] as const) {
    t.mock.method(root, method, () => pending)
  }

  assert.equal(users.set('1', 42), pending)
  assert.equal(users.delete('1'), pending)
  assert.equal(users.deleteByTags(['active']), pending)
  assert.equal(users.updateValidity('1', null), pending)
  assert.equal(users.getMetadata('1'), pending)
  assert.equal(users.updateMetadata('1', {}), pending)

  assert.throws(() => users.set('', 42), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.throws(() => users.delete(''), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.throws(() => users.deleteByTags(['::private']), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.throws(() => users.updateValidity('', null), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.throws(() => users.getMetadata(''), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.throws(() => users.updateMetadata('', {}), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.throws(() => users.children(''), { code: 'MEMORIA_INVALID_OPTIONS' })
})

test('worker clients own the mapping even when the host uses a different convention', async () => {
  await using host = createCache({ namespace: { mapper: () => assert.fail('Unexpected server mapping') } })
  await using server = await createWorkerServer({ cache: host })
  await using client = await createWorkerCache({
    messagePort: attachPort(),
    namespace: {
      formatter: (name, id) => `${name}:${id}`,
      mapper: key => {
        const [namespace, id] = key.split(':')
        return id ? { namespace, id } : undefined
      }
    }
  })
  assert.equal(server.status, 'ready')
  const users = client.namespace('users')
  assert.equal(client.ref('users:1'), users.ref('1'))
  assert.ok(client.belongsTo('other/1'))
  await users.set('1', 42, { tags: ['active'] })
  await client.set('users:2', 43, { parentIds: ['users:1'] })
  await client.set('other/1', 44, { tags: ['active'] })
  assert.deepEqual(await host.list(), ['users:1', 'users:2', 'other/1'])
  assert.deepEqual(await users.list(), ['1', '2'])
  assert.deepEqual(await users.children('1'), ['2'])
  assert.deepEqual(await users.listByTags(['active']), ['1'])
  const stored = await host.get('users:1')
  assert.deepEqual(stored?.tags, ['active'])
  assert.throws(() => users.ref('bad:id'), { code: 'MEMORIA_INVALID_OPTIONS' })
  assert.throws(() => users.listByTags(['::namespace:users']), { code: 'MEMORIA_INVALID_OPTIONS' })
  await assert.rejects(host.namespace('users').list(), /Unexpected server mapping/)

  await users.deleteByTags(['active'])
  assert.deepEqual(await host.list(), ['other/1'])
  await client.deleteByTags(['active'])
  assert.deepEqual(await host.list(), [])
})

test('invalid internal tags and mismatched mappings fail before exposing entries', async () => {
  await using root = createCache()
  const options = { tags: ['public'], internalTag: 'invalid' }
  await assert.rejects(root.set('a', 1, options), { code: 'MEMORIA_INVALID_OPTIONS' })
  await using server = await createWorkerServer({ cache: root })
  await using client = await createWorkerCache({ messagePort: attachPort(), namespace: { mapper: () => undefined } })
  assert.equal(server.status, 'ready')
  await root.set('users/1', 42)
  await assert.rejects(client.namespace('users').list(), { code: 'MEMORIA_INVALID_OPTIONS' })
})
