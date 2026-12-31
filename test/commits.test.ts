import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createCommits } from '../src/brokers/kafka/commits.ts'
import { createGate } from './support/gate.ts'
import { until } from './support/until.ts'

type Batch = readonly [partition: number, offset: bigint][]

test('commits: offsets that arrive during a request leave together in the next one', async () => {
  const first = createGate()
  const stored: Batch[] = []
  const commits = createCommits(async (offsets) => {
    stored.push(offsets)
    if (stored.length === 1) await first.opened
  })
  commits.add(0, 1n)
  commits.add(0, 2n)
  commits.add(0, 3n)
  commits.add(1, 7n)
  first.open()
  await commits.stop()
  assert.deepEqual(stored, [
    [[0, 1n]],
    [
      [0, 3n],
      [1, 7n],
    ],
  ])
})

test('commits: a pause waits for the request under way, and keeps the rest', async () => {
  const first = createGate()
  const stored: Batch[] = []
  const commits = createCommits(async (offsets) => {
    stored.push(offsets)
    if (stored.length === 1) await first.opened
  })
  commits.add(0, 1n)
  let isPaused = false
  const paused = commits.pause().then(() => {
    isPaused = true
  })
  commits.add(0, 2n)
  await new Promise((r) => setTimeout(r, 10))
  assert.equal(isPaused, false)
  first.open()
  await paused
  await new Promise((r) => setTimeout(r, 10))
  assert.equal(stored.length, 1)
  commits.resume()
  await until(() => stored.length === 2)
  assert.deepEqual(stored[1], [[0, 2n]])
})

test('commits: finish stores one partition during a pause, and only once', async () => {
  const stored: Batch[] = []
  const commits = createCommits(async (offsets) => {
    stored.push(offsets)
    throw new Error('Kafka says no')
  })
  await commits.pause()
  commits.add(0, 5n)
  commits.add(1, 6n)
  await commits.finish(0)
  await commits.finish(0)
  await commits.finish(2)
  assert.deepEqual(stored, [[[0, 5n]]])
})
