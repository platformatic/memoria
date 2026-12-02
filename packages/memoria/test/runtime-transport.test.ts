import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import { createProvider } from '../src/provider.ts'
import type * as ServerModule from '../src/server.ts'

test('a runtime without postMessageToThread supports supplied ports but rejects thread-ID routing', async (t): Promise<void> => {
  const providerModule = new URL('../src/server.ts?missing-thread-transport', import.meta.url)
  const workerThreads = `
    export { MessageChannel, MessagePort } from 'node:worker_threads'
    export const postMessageToThread = undefined
  `
  const hook = registerHooks({
    resolve (specifier, context, next) {
      if (specifier === 'node:worker_threads' && context.parentURL === providerModule.href) {
        return { url: `data:text/javascript,${encodeURIComponent(workerThreads)}`, shortCircuit: true }
      }
      return next(specifier, context)
    }
  })
  t.after((): void => hook.deregister())
  const { createWorkerProvider } = (await import(providerModule.href)) as typeof ServerModule
  await assert.rejects(createWorkerProvider({ threadId: 1 }), {
    code: 'MEMORIA_CONNECT_FAILED',
    message: /postMessageToThread is unavailable/
  })
  const local = createProvider()
  t.after(() => local.close())
  assert.equal(local.status, 'ready')

  const { port1, port2 } = new MessageChannel()
  t.after(() => port2.close())
  port2.postMessage({ type: 'plt.memoria.ready' })
  const remote = await createWorkerProvider({ messagePort: port1 })
  t.after(() => remote.close())
  assert.equal(remote.status, 'ready')
})
