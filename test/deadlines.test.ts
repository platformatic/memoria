import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Deadlines } from '../src/deadlines.ts'

test('renewing then deleting a key leaves only live deadlines', () => {
  const deadlines = new Deadlines()
  deadlines.set('first', 1)
  deadlines.set('last', 1000)

  // These stale deadlines cannot be removed by peeking while the first key is live.
  for (let at = 2; at < 100; at++) {
    deadlines.set('renewed', at)
    assert.equal(deadlines.first?.id, 'first')
  }

  deadlines.set('renewed', null)
  deadlines.set('first', null)
  assert.deepEqual(deadlines.first, { id: 'last', at: 1000 })

  deadlines.set('last', null)
  assert.equal(deadlines.first, undefined)
})
