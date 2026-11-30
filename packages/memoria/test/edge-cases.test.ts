import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { MessageChannel } from 'node:worker_threads'
import { Cache, Provider } from '../src/index.ts'
import { Protocol } from '../src/shared.ts'
import { isValidName } from '../src/validators.ts'

test('the validators entry point exposes name validation', (): void => {
  assert.equal(isValidName('valid:name'), true)
  assert.equal(isValidName('invalid::name'), false)
})

test('a local cache supports tag iteration but rejects connect and late subscribers', async (): Promise<void> => {
  const cache = new Cache()
  try {
    await assert.rejects(cache.connect(), { code: 'MEMORIA_INVALID_OPTIONS' })
    await cache.set('a', 1, { tags: ['tag'] })
    assert.deepEqual(await Array.fromAsync(cache.listByTagsIterator(['tag'])), ['a'])
  } finally {
    await cache.close()
  }
  assert.throws((): unknown => cache.subscribe((): void => {}), { code: 'MEMORIA_CLOSED' })
  assert.throws((): unknown => cache.onClose((): void => {}), { code: 'MEMORIA_CLOSED' })
  cache['toggleSubscription'](true)
})

test('remote subscription waits for readiness before sending a message', async (t): Promise<void> => {
  const { port1, port2 } = new MessageChannel()
  const cache = new Cache({ messagePort: port1 })
  t.after((): void => {
    port1.close()
    port2.close()
  })
  const messages: unknown[] = []
  port2.on('message', (message): void => {
    messages.push(message.type)
  })
  cache.subscribe((): void => {})
  await setImmediate()
  assert.deepEqual(messages, [])
  const subscription = once(port2, 'message')
  port2.postMessage({ type: Protocol.READY })
  await cache.connect()
  await subscription
  assert.deepEqual(messages, [Protocol.SUBSCRIBE])
  await cache.close()
})

test('a connection hook that fails after readiness resets cache status', async (t): Promise<void> => {
  const cause = new Error('extension failed')
  class FailingCache extends Cache {
    protected override async connectPort (): Promise<void> {
      await super.connectPort()
      throw cause
    }
  }

  const { port1, port2 } = new MessageChannel()
  const cache = new FailingCache({ messagePort: port1 })
  t.after(async (): Promise<void> => {
    port2.close()
    await cache.close()
  })
  port2.postMessage({ type: Protocol.READY })
  await assert.rejects(cache.connect(), cause)
  assert.equal(cache.status, 'initializing')
})

test('a provider rejects subscribers while initializing and ignores a late timer after close', async (): Promise<void> => {
  class InitializingProvider extends Provider {
    constructor () {
      super()
      this.lifecycleStatus = 'initializing'
    }
  }

  const provider = new InitializingProvider()
  const listener = (): void => {}
  assert.throws((): unknown => provider.subscribe(listener), { code: 'MEMORIA_NOT_INITIALIZED' })
  await provider.close()
  assert.throws((): unknown => provider.subscribe(listener), { code: 'MEMORIA_CLOSED' })
  provider['schedule']()
  await provider['onExpirationTimer']()
})

test('throwing cache and provider listeners warn without interrupting writes', async (t): Promise<void> => {
  const warn = t.mock.method(process, 'emitWarning', (): void => {})
  const cacheFailure = new Error('cache listener failed')
  const providerFailure = new Error('provider listener failed')
  const provider = new Provider()
  const cache = new Cache({ provider })
  t.after(async (): Promise<void> => {
    await cache.close()
    await provider.close()
  })
  cache.subscribe(async (): Promise<never> => {
    throw cacheFailure
  })
  provider.subscribe((): never => {
    throw providerFailure
  })

  await cache.set('a', 1)
  assert.equal((await cache.get('a'))?.value, 1)
  const warnings = warn.mock.calls.map((call): unknown => call.arguments[0])
  assert.equal(warnings.length, 2)
  assert.ok(warnings.includes(cacheFailure))
  assert.ok(warnings.includes(providerFailure))
})
