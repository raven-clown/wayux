import assert from 'node:assert/strict'
import { test } from 'node:test'
import * as fc from 'fast-check'
import { createOffsets } from '../src/brokers/kafka/offsets.ts'

test('offsets: work that ends in order is committed one by one', () => {
  const offsets = createOffsets()
  for (const offset of [0n, 1n, 2n]) offsets.start(offset)
  assert.equal(offsets.waiting, 3)
  assert.deepEqual(
    [0n, 1n, 2n].map((offset) => offsets.done(offset)),
    [1n, 2n, 3n],
  )
  assert.equal(offsets.waiting, 0)
})

test('offsets: nothing passes work that still runs', () => {
  const offsets = createOffsets()
  for (const offset of [1n, 2n, 3n, 4n]) offsets.start(offset)
  assert.equal(offsets.done(3n), null)
  assert.equal(offsets.done(2n), null)
  assert.equal(offsets.waiting, 4, 'finished work also waits for its commit')
  assert.equal(offsets.done(1n), 4n)
  assert.equal(offsets.waiting, 1)
  assert.equal(offsets.done(4n), 5n)
})

test('offsets: a compacted topic has gaps', () => {
  const offsets = createOffsets()
  for (const offset of [5n, 9n, 20n]) offsets.start(offset)
  assert.equal(offsets.done(9n), null)
  assert.equal(offsets.done(5n), 10n)
  assert.equal(offsets.done(20n), 21n)
})

test('offsets: work that ends twice, or never started, commits nothing', () => {
  const offsets = createOffsets()
  offsets.start(1n)
  offsets.start(2n)
  assert.equal(offsets.done(7n), null)
  assert.equal(offsets.done(1n), 2n)
  assert.equal(offsets.done(1n), null)
  assert.equal(offsets.waiting, 1)
})

test('offsets: 1,000 random runs never commit past the first one that still runs', () => {
  // The gap to the next offset, and when that work ends.
  const work = fc.record({ gap: fc.integer({ min: 1, max: 3 }), end: fc.nat(1_000) })
  const check = (list: { gap: number; end: number }[]) => {
    const offsets = createOffsets()
    let last = 0n
    const running = list.map(({ gap, end }) => {
      last += BigInt(gap)
      return { offset: last, end }
    })
    for (const { offset } of running) offsets.start(offset)
    let committed = 0n
    for (const ended of running.toSorted((a, b) => a.end - b.end)) {
      const commit = offsets.done(ended.offset)
      running.splice(running.indexOf(ended), 1)
      const first = running[0]?.offset ?? last + 1n
      if (commit !== null) {
        assert.ok(commit > committed, 'a commit never goes back')
        committed = commit
      }
      assert.ok(committed <= first, 'work that still runs is never committed')
      assert.equal(offsets.waiting === 0, running.length === 0)
    }
    assert.equal(committed, list.length ? last + 1n : 0n, 'all of it is committed at the end')
  }
  fc.assert(fc.property(fc.array(work, { maxLength: 60 }), check), { numRuns: 1_000 })
})
