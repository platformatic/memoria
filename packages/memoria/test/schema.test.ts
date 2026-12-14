import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import { setImmediate } from 'node:timers/promises'
import { once } from 'node:events'
import type { StandardSchemaV1 } from '@standard-schema/spec'
import {
  createCache,
  createMemoryCache,
  createWorkerCache,
  createWorkerServer,
  Protocol,
  type Cache
} from '../src/index.ts'
import { validateSchema, validateValue } from '../src/schema.ts'

interface User {
  name: string
  age: number
}

const userSchema: StandardSchemaV1<User, User> = {
  '~standard': {
    version: 1,
    vendor: 'test',
    validate (value: unknown) {
      if (
        typeof value === 'object' &&
        value !== null &&
        'name' in value &&
        typeof value.name === 'string' &&
        'age' in value &&
        typeof value.age === 'number' &&
        Number.isInteger(value.age) &&
        value.age >= 0
      ) {
        return { value: value as User }
      }

      return { issues: [{ message: 'A user with a name and a non-negative integer age is required.' }] }
    }
  }
}

interface Fixture {
  cache: Cache<User>
  backing: Cache<User>
}

async function fixture (
  t: TestContext,
  mode: string,
  schema: StandardSchemaV1<User, User> = userSchema
): Promise<Fixture> {
  const backing = createMemoryCache<User>({ schema: mode === 'worker-client' ? undefined : schema })
  if (mode === 'memory') {
    t.after(() => backing.close())
    return { cache: backing, backing }
  }

  const server = await createWorkerServer({ cache: backing, closeCache: true, name: 'schema' })
  const { port1, port2 } = new MessageChannel()
  process.emit('workerMessage', { type: Protocol.CONNECT, name: 'schema', port: port2 }, 0)
  const cache = await createWorkerCache<User>({
    messagePort: port1,
    schema: mode === 'worker-client' ? schema : undefined
  })
  t.after(async () => {
    await cache.close()
    await server.close()
  })
  return { cache, backing }
}

test('schema configuration requires the Standard Schema v1 contract', () => {
  validateSchema(undefined)
  validateSchema(userSchema)
  validateSchema(Object.assign(() => {}, { '~standard': userSchema['~standard'] }))
  for (const schema of [
    null,
    false,
    1,
    'schema',
    () => {},
    {},
    { '~standard': null },
    { '~standard': { version: 2, vendor: 'test', validate: () => ({ value: 1 }) } },
    { '~standard': { version: 1, validate: () => ({ value: 1 }) } },
    { '~standard': { version: 1, vendor: 'test' } },
    { Check: () => true, Errors: () => [] }
  ]) {
    assert.throws(() => createCache({ schema: schema as never }), { code: 'MEMORIA_INVALID_OPTIONS' })
  }
})

test('validator exceptions and reported issues retain their causes', async () => {
  const cause = new Error('validator failed')
  const schema: StandardSchemaV1<number, number> = {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate: () => {
        throw cause
      }
    }
  }
  await assert.rejects(validateValue(schema, 1), { code: 'MEMORIA_VALIDATION_FAILED', cause })
  await assert.rejects(validateValue(userSchema, { name: 'Ada', age: -1 }), error => {
    assert.equal(Reflect.get(error as Error, 'code'), 'MEMORIA_VALIDATION_FAILED')
    assert.ok(Array.isArray((error as Error).cause))
    return true
  })
})

test('the cache type is inferred from a Standard Schema', async () => {
  const cache = createCache({ schema: userSchema })
  await cache.set('ada', { name: 'Ada', age: 36 })
  const entry = await cache.get('ada')
  const value: User | undefined = entry?.value
  assert.deepEqual(value, { name: 'Ada', age: 36 })
  await cache.close()
})

test('a disconnect during worker input validation cannot send a late write', async t => {
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  const schema: StandardSchemaV1<User, User> = {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate: async value => {
        started.resolve()
        await release.promise
        return userSchema['~standard'].validate(value)
      }
    }
  }
  const backing = createCache<User>()
  const server = await createWorkerServer({ cache: backing, closeCache: true, name: 'disconnect-schema' })
  const { port1, port2 } = new MessageChannel()
  process.emit('workerMessage', { type: Protocol.CONNECT, name: 'disconnect-schema', port: port2 }, 0)
  const cache = await createWorkerCache({ messagePort: port1, schema })
  t.after(() => cache.close())
  const send = t.mock.method(port1, 'postMessage')
  const pending = cache.set('ada', { name: 'Ada', age: 36 })
  const rejected = assert.rejects(pending, { code: 'MEMORIA_DISCONNECTED' })
  await started.promise
  const disconnected = once(port1, 'close')
  await server.close()
  await disconnected
  release.resolve()
  await rejected
  await cache.close()
  assert.equal(send.mock.callCount(), 0)
})

test('a reply received before disconnect is validated only once', async t => {
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  const validate = t.mock.fn(async (value: unknown) => {
    started.resolve()
    await release.promise
    return userSchema['~standard'].validate(value)
  })
  const { port1, port2 } = new MessageChannel()
  port2.postMessage({ type: Protocol.READY })
  await using cache = await createWorkerCache<User>({
    messagePort: port1,
    schema: { '~standard': { version: 1, vendor: 'test', validate } }
  })
  const request = once(port2, 'message')
  const pending = cache.get('ada')
  const [message] = await request
  const reply = { type: Protocol.RESPONSE, id: message.id, result: { value: { name: 'Ada', age: 36 } } }
  port2.postMessage(reply)
  await started.promise
  const disconnected = once(port1, 'close')
  port2.postMessage(reply)
  port2.close()
  await disconnected
  release.resolve()
  assert.deepEqual(await pending, reply.result)
  assert.equal(validate.mock.callCount(), 1)
})

test('worker shutdown also drains asynchronous validation of received values', async t => {
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  let reading = false
  const schema: StandardSchemaV1<User, User> = {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate: async value => {
        if (reading) {
          started.resolve()
          await release.promise
        }
        return userSchema['~standard'].validate(value)
      }
    }
  }
  const { cache } = await fixture(t, 'worker-client', schema)
  await cache.set('ada', { name: 'Ada', age: 36 })
  reading = true
  const pending = cache.get('ada')
  await started.promise
  const closing = cache.close()
  await setImmediate()
  assert.equal(cache.status, 'closing')
  release.resolve()
  const entry = await pending
  await closing
  assert.equal(entry?.value.name, 'Ada')
})

for (const mode of ['memory', 'worker-client', 'worker-host']) {
  test(`${mode}: invalid replacements preserve entries and descendants`, async t => {
    const { cache } = await fixture(t, mode)
    await cache.set('parent', { name: 'Ada', age: 36 })
    await cache.set('child', { name: 'Grace', age: 40 }, { parentIds: ['parent'] })
    await assert.rejects(cache.set('parent', { name: 'Ada', age: -1 }), { code: 'MEMORIA_VALIDATION_FAILED' })
    const parent = await cache.get('parent')
    const child = await cache.get('child')
    assert.equal(parent?.value.age, 36)
    assert.equal(child?.value.name, 'Grace')
    assert.equal(await cache.get('missing'), undefined)
  })

  test(`${mode}: reads, listings, and iterators validate every returned value`, async t => {
    const { cache, backing } = await fixture(t, mode)
    await cache.set('parent', { name: 'Ada', age: 36 })
    await cache.set('child', { name: 'Grace', age: 40 }, { parentIds: ['parent'], tags: ['users'] })
    const stored = await backing.get('child')
    assert.ok(stored)
    // The test schema preserves references so mutation can simulate invalid stored data.
    stored.value.age = -1

    await assert.rejects(cache.get('child'), { code: 'MEMORIA_VALIDATION_FAILED' })
    await assert.rejects(cache.list({ withValues: true }), { code: 'MEMORIA_VALIDATION_FAILED' })
    await assert.rejects(cache.listByTags(['users'], { withValues: true }), { code: 'MEMORIA_VALIDATION_FAILED' })
    await assert.rejects(cache.children('parent', { withValues: true }), { code: 'MEMORIA_VALIDATION_FAILED' })
    await assert.rejects(Array.fromAsync(cache.listIterator({ withValues: true, batchSize: 1 })), {
      code: 'MEMORIA_VALIDATION_FAILED'
    })
    await assert.rejects(Array.fromAsync(cache.listByTagsIterator(['users'], { withValues: true })), {
      code: 'MEMORIA_VALIDATION_FAILED'
    })
    await assert.rejects(Array.fromAsync(cache.childrenIterator('parent', { withValues: true })), {
      code: 'MEMORIA_VALIDATION_FAILED'
    })

    // ID-only operations and deletion do not need to interpret invalid values.
    assert.deepEqual(await cache.listByTags(['users']), ['child'])
    assert.deepEqual(await cache.children('parent'), ['child'])
    assert.deepEqual(await cache.list(), ['parent', 'child'])
    await cache.delete('child')
    assert.equal(await cache.get('child'), undefined)
  })

  test(`${mode}: asynchronous validation is drained during shutdown`, async t => {
    const started = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const schema: StandardSchemaV1<User, User> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: async value => {
          started.resolve()
          await release.promise
          return userSchema['~standard'].validate(value)
        }
      }
    }
    const { cache } = await fixture(t, mode, schema)
    const pending = cache.set('ada', { name: 'Ada', age: 36 })
    await started.promise
    const closing = cache.close()
    await setImmediate()
    assert.equal(cache.status, 'closing')
    release.resolve()
    await pending
    await closing
    assert.equal(cache.status, 'closed')
  })

  test(`${mode}: compatible transformations are used on writes and reads`, async t => {
    const schema: StandardSchemaV1<User, User> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: async value => {
          const result = await userSchema['~standard'].validate(value)
          if (result.issues) {
            return result
          }

          return { value: { ...result.value, name: result.value.name.trim() } }
        }
      }
    }
    const { cache } = await fixture(t, mode, schema)
    await cache.set('ada', { name: ' Ada ', age: 36 }, { tags: ['users'] })
    const entry = await cache.get('ada')
    assert.equal(entry?.value.name, 'Ada')
    const entries = await cache.list({ withValues: true })
    assert.equal(entries[0].value.name, 'Ada')
  })
}
