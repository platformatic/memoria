import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import { ValkeyProvider } from '../src/index.ts'

for (const [code, expected] of [
  ['ERR_MODULE_NOT_FOUND', 'MEMORIA_MISSING_DEPENDENCY'],
  ['ERR_DLOPEN_FAILED', 'MEMORIA_STORAGE_ERROR']
]) {
  test(`driver load error ${code} is reported as ${expected}`, async t => {
    const cause = Object.assign(new Error('driver unavailable'), { code })
    const hook = registerHooks({
      resolve (specifier, context, next) {
        if (specifier === 'iovalkey') {
          throw cause
        }
        return next(specifier, context)
      }
    })
    t.after(() => hook.deregister())
    const provider = new ValkeyProvider({ prefix: 'optional' })
    await assert.rejects(provider.connect(), { code: expected, cause })
  })
}
