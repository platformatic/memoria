import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createProvider } from '../src/provider.ts'
import { Protocol } from '../src/shared.ts'
import type { CacheEvent, Entry, ProviderAPI } from '../src/types.ts'

test('a provider implements typed operations and single-page listings', async t => {
  const provider: ProviderAPI<number> = createProvider<number>()
  t.after(() => provider.close())
  const events: CacheEvent[] = []
  provider.subscribe((event): void => {
    events.push(event)
  })

  assert.equal(provider.status, 'ready')
  await provider.dispatch({ type: Protocol.SET, key: 'parent', value: 1 }, 'client')
  await provider.dispatch(
    {
      type: Protocol.SET,
      key: 'child',
      value: 2,
      options: { parentIds: ['parent'], tags: ['tag'] }
    },
    'client'
  )
  const entry: Entry<number> | undefined = await provider.dispatch({ type: Protocol.GET, key: 'child' }, 'client')
  assert.equal(entry?.value, 2)
  assert.deepEqual(
    events.map(event => event.source),
    ['client', 'client']
  )

  const entries: Entry<number>[] = await provider.dispatch(
    {
      type: Protocol.LIST,
      options: { offset: 1, limit: 1, withValues: true }
    },
    'client'
  )
  assert.deepEqual(
    entries.map(item => item.id),
    ['child']
  )
  const ids: string[] = await provider.dispatch(
    {
      type: Protocol.LIST_BY_TAGS,
      tags: ['tag'],
      options: { offset: 0, limit: 1 }
    },
    'client'
  )
  assert.deepEqual(ids, ['child'])
  assert.deepEqual(
    await provider.dispatch(
      {
        type: Protocol.CHILDREN,
        key: 'parent',
        options: { offset: 0, limit: 1 }
      },
      'client'
    ),
    ['child']
  )

  const expiresAt = Date.now() + 60_000
  await provider.dispatch({ type: Protocol.UPDATE_VALIDITY, key: 'parent', expiresAt }, 'client')
  assert.equal((await provider.dispatch({ type: Protocol.GET, key: 'child' }, 'client'))?.expiresAt, expiresAt)
  await provider.dispatch({ type: Protocol.DELETE, key: 'parent' }, 'client')
  assert.equal(await provider.dispatch({ type: Protocol.GET, key: 'child' }, 'client'), undefined)
})

test('provider pages validate bounds and allow empty pages', async t => {
  const provider: ProviderAPI = createProvider()
  t.after(() => provider.close())

  for (const options of [
    { offset: -1, limit: 1 },
    { offset: 0, limit: -1 },
    { offset: 0.5, limit: 1 }
  ]) {
    await assert.rejects(provider.dispatch({ type: Protocol.LIST, options }, 'client'), {
      code: 'MEMORIA_INVALID_OPTIONS'
    })
    await assert.rejects(provider.dispatch({ type: Protocol.LIST_BY_TAGS, tags: ['tag'], options }, 'client'), {
      code: 'MEMORIA_INVALID_OPTIONS'
    })
    await assert.rejects(provider.dispatch({ type: Protocol.CHILDREN, key: 'parent', options }, 'client'), {
      code: 'MEMORIA_INVALID_OPTIONS'
    })
  }
  assert.deepEqual(await provider.dispatch({ type: Protocol.LIST, options: { offset: 0, limit: 0 } }, 'client'), [])
})

test('non-listing operations ignore unrelated pagination options', async t => {
  const provider: ProviderAPI<number> = createProvider<number>()
  t.after(() => provider.close())
  const setOptions = { ttl: 60_000, offset: -1, limit: -1 }
  const getOptions = { allowStale: true, offset: -1, limit: -1 }

  await provider.dispatch({ type: Protocol.SET, key: 'key', value: 1, options: setOptions }, 'client')
  const entry = await provider.dispatch({ type: Protocol.GET, key: 'key', options: getOptions }, 'client')
  assert.equal(entry?.value, 1)
})

test('provider close drains accepted operations and notifies listeners once', async () => {
  const provider: ProviderAPI<number> = createProvider<number>()
  const closed: (Error | undefined)[] = []
  const unsubscribe = provider.onClose((): never => {
    assert.fail('An unsubscribed listener must not run.')
  })
  unsubscribe()
  provider.onClose((error): void => {
    assert.equal(provider.status, 'closed')
    closed.push(error)
  })

  const pending = provider.dispatch({ type: Protocol.SET, key: 'key', value: 1 }, 'client')
  const closing = provider.close()
  assert.equal(provider.status, 'closing')
  assert.equal(provider.close(), closing)
  await assert.rejects(provider.dispatch({ type: Protocol.GET, key: 'key' }, 'client'), { code: 'MEMORIA_CLOSED' })
  assert.throws(() => provider.subscribe(() => {}), { code: 'MEMORIA_CLOSED' })
  assert.throws(() => provider.onClose(() => {}), { code: 'MEMORIA_CLOSED' })
  await pending
  await closing
  assert.equal(provider.status, 'closed')
  assert.deepEqual(closed, [undefined])
})
