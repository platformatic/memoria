import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { MessageChannel } from 'node:worker_threads'
import { Provider, Server } from '../src/index.ts'

test('a server without options starts and closes its own provider', async (t): Promise<void> => {
  const closeProvider = t.mock.method(Provider.prototype, 'close')
  const server = new Server()

  try {
    await server.start()
    assert.equal(server.status, 'ready')
    assert.match(server.id, /^[\da-f-]{36}$/)
  } finally {
    await server.close()
  }

  assert.equal(closeProvider.mock.callCount(), 1)
  await assert.rejects(server.start(), { code: 'MEMORIA_CLOSED' })
})

test('server startup rejects providers that are not ready', async (t): Promise<void> => {
  class InitializingProvider extends Provider {
    constructor () {
      super()
      this.lifecycleStatus = 'initializing'
    }
  }

  const provider = new InitializingProvider()
  const server = new Server({ provider })
  t.after((): Promise<void> => server.close())
  await assert.rejects(server.start(), { code: 'MEMORIA_NOT_INITIALIZED' })
  await provider.close()
  await assert.rejects(server.start(), { code: 'MEMORIA_CLOSED' })
})

test('server startup can retry after a hook fails after readiness', async (t): Promise<void> => {
  const cause = new Error('startup hook failed')
  class RetryServer extends Server {
    protected override async startListening (): Promise<void> {
      await super.startListening()
      throw cause
    }
  }
  const server = new RetryServer()
  t.after((): Promise<void> => server.close())
  await assert.rejects(server.start(), cause)
  assert.equal(server.status, 'initializing')
  await assert.rejects(server.start(), cause)
})

test('server startup wraps listener registration failures', async (t): Promise<void> => {
  const cause = new Error('listener registration failed')
  const server = new Server()
  t.after((): Promise<void> => server.close())
  t.mock.method(
    process,
    'on',
    (): never => {
      throw cause
    },
    { times: 1 }
  )
  await assert.rejects(server.start(), { code: 'MEMORIA_INITIALIZATION_FAILED', cause })
})

test('server close wraps an owned provider failure', async (t): Promise<void> => {
  const cause = new Error('provider cleanup failed')
  t.mock.method(Provider.prototype, 'close', async (): Promise<never> => {
    throw cause
  })
  const server = new Server()
  await assert.rejects(server.close(), { code: 'MEMORIA_CLOSE_FAILED', cause })
  assert.equal(server.status, 'closed')
})

test('server reports a rejected message hook but ignores messages after close', async (t): Promise<void> => {
  const cause = new Error('message hook failed')
  class FailingServer extends Server {
    protected override async handleMessage (): Promise<never> {
      throw cause
    }
  }
  const warn = t.mock.method(process, 'emitWarning', (): void => {})
  const server = new FailingServer()
  t.after((): Promise<void> => server.close())
  await server.start()
  const { port1, port2 } = new MessageChannel()
  t.after((): void => {
    port1.close()
    port2.close()
  })

  // Call the message hook directly to control when its rejection is observed.
  server['onPortMessage'](port1, 'message')
  await setImmediate()
  await server.close()
  server['onPortMessage'](port1, 'late message')
  await setImmediate()
  assert.deepEqual(
    warn.mock.calls.map((call): unknown => call.arguments[0]),
    [cause]
  )
})

test('a server leaves a supplied provider open', async (): Promise<void> => {
  const provider = new Provider()
  const server = new Server({ provider })

  try {
    await server.start()
    await server.close()
    assert.equal(provider.status, 'ready')
  } finally {
    await server.close()
    await provider.close()
  }
})
