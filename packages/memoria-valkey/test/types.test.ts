import assert from 'node:assert/strict'
import { test } from 'node:test'
import * as types from '../src/types.ts'

test('type-only contracts expose no runtime values', () => {
  assert.deepEqual(Object.keys(types), [])
})
