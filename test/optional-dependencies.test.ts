import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import { Cache } from '../src/index.ts'

test('thread-id initialization reports an unavailable runtime transport', async t => {
  const hook = registerHooks({
    resolve (specifier, context, next) {
      if (specifier === 'node:worker_threads' && context.parentURL?.endsWith('/cache.ts')) {
        return { url: 'data:text/javascript,export {}', shortCircuit: true }
      }
      return next(specifier, context)
    }
  })
  t.after(() => hook.deregister())
  const cache = new Cache({ threadId: 1 })
  await assert.rejects(
    cache.initialize(),
    error => error instanceof Error && String(error.cause).includes('postMessageToThread is unavailable')
  )
})
