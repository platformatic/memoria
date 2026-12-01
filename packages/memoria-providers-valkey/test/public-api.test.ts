import assert from 'node:assert/strict'
import { test } from 'node:test'
import * as types from '../src/types.ts'
import { createValkeyProvider, createValkeyServer } from '../src/index.ts'

test('type-only contracts expose no runtime values and provider factories are public', () => {
  assert.deepEqual(Object.keys(types), [])
  assert.equal(typeof createValkeyProvider, 'function')
  assert.equal(typeof createValkeyServer, 'function')
})
