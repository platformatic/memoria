import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import type * as CacheModule from '../src/cache.ts'

test('connecting by thread ID reports an unavailable runtime transport', async (t): Promise<void> => {
  const cacheModule = new URL('../src/cache.ts?missing-transport', import.meta.url)
  const workerThreads = `
    export { MessageChannel } from 'node:worker_threads'
    export const postMessageToThread = undefined
  `
  const hook = registerHooks({
    resolve (specifier, context, next) {
      if (specifier === 'node:worker_threads' && context.parentURL === cacheModule.href) {
        return { url: `data:text/javascript,${encodeURIComponent(workerThreads)}`, shortCircuit: true }
      }
      return next(specifier, context)
    }
  })
  t.after((): void => hook.deregister())
  const { Cache } = (await import(cacheModule.href)) as typeof CacheModule
  const cache = new Cache({ threadId: 1 })
  t.after((): Promise<void> => cache.close())
  await assert.rejects(cache.connect(), {
    code: 'MEMORIA_CONNECT_FAILED',
    message: /postMessageToThread is unavailable/
  })
})
