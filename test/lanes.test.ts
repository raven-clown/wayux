import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createLanes } from '../src/brokers/kafka/lanes.ts'
import { until } from './support/until.ts'

const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

/** Work that ends when the test says so. */
function gate() {
  let open = () => {}
  const opened = new Promise<void>((resolve) => {
    open = resolve
  })
  return { open, opened }
}

test('lanes: a key keeps its order, and keys run together up to the limit', async () => {
  const lanes = createLanes(3)
  const log: Record<string, number[]> = {}
  let running = 0
  let most = 0
  for (let i = 0; i < 60; i++) {
    const key = `k${i % 6}`
    const run = async () => {
      most = Math.max(most, ++running)
      await pause(Math.random() * 3)
      running--
      log[key] = [...(log[key] ?? []), i]
    }
    lanes.add({ partition: 0, key, run })
  }
  await until(() => Object.values(log).flat().length === 60)
  assert.equal(most, 3)
  for (const [key, seen] of Object.entries(log)) {
    assert.deepEqual(
      seen,
      seen.toSorted((a, b) => a - b),
      key,
    )
  }
  assert.equal(lanes.size, 0, 'finished keys leave memory')
})

test('lanes: a slow key does not hold up others, and work without a key has no order', async () => {
  const lanes = createLanes(2)
  const slow = gate()
  const log: string[] = []
  const add = (name: string, key: string | undefined, wait?: Promise<void>) =>
    lanes.add({
      partition: 0,
      key,
      async run() {
        await wait
        log.push(name)
      },
    })
  add('slow 1', 'slow', slow.opened)
  add('slow 2', 'slow')
  add('other', 'other')
  add('none 1', undefined)
  add('none 2', undefined)
  await until(() => log.length === 3)
  assert.deepEqual(log, ['other', 'none 1', 'none 2'])
  slow.open()
  await until(() => log.length === 5)
  assert.deepEqual(log.slice(3), ['slow 1', 'slow 2'])
})

test('lanes: the same key in two partitions is two keys', async () => {
  const lanes = createLanes(2)
  const slow = gate()
  let isDone = false
  lanes.add({ partition: 0, key: 'k', run: () => slow.opened })
  lanes.add({
    partition: 1,
    key: 'k',
    async run() {
      isDone = true
    },
  })
  await until(() => isDone)
  slow.open()
  await lanes.stop()
})

test('lanes: rejected work runs again before the next of its key, and others go first', async () => {
  const lanes = createLanes(1, 20)
  const log: string[] = []
  const add = (name: string, key: string, failures = 0) =>
    lanes.add({
      partition: 0,
      key,
      async run(deliveries) {
        log.push(`${name}#${deliveries}`)
        if (deliveries <= failures) throw new Error('later')
      },
    })
  add('a1', 'a', 2)
  add('a2', 'a')
  add('b1', 'b')
  await until(() => log.length === 5)
  assert.deepEqual(log, ['a1#1', 'b1#1', 'a1#2', 'a1#3', 'a2#1'])
  assert.equal(lanes.size, 0)
})

test('lanes: the wait between two runs grows', async () => {
  const lanes = createLanes(1, 40)
  const times: number[] = []
  lanes.add({
    partition: 0,
    key: 'a',
    async run(deliveries) {
      times.push(performance.now())
      if (deliveries < 4) throw new Error('later')
    },
  })
  await until(() => times.length === 4)
  const waits = times.slice(1).map((time, i) => time - times[i]!)
  // Timers may fire a little early, and late on a busy computer.
  for (const [i, least] of [40, 80, 160].entries()) assert.ok(waits[i]! > least - 5, `${waits}`)
})

test('lanes: drop ends one partition, waits for what runs there, and the other goes on', async () => {
  const lanes = createLanes(4, 10)
  const slow = gate()
  const log: string[] = []
  const add = (name: string, partition: number, run: () => Promise<void> = async () => {}) =>
    lanes.add({
      partition,
      key: name[0],
      async run() {
        await run()
        log.push(name)
      },
    })
  add('a1', 0, () => slow.opened)
  add('a2', 0)
  add('b1', 0, () => Promise.reject(new Error('later')))
  add('b2', 0)
  add('c1', 1, () => slow.opened)
  add('c2', 1)
  await pause(5)

  let isDropped = false
  const dropped = lanes.drop(0).then(() => {
    isDropped = true
  })
  await pause(40)
  assert.equal(isDropped, false, 'it waits for the work that runs')
  assert.deepEqual(log, [], 'work that waits for its next try does not come back')
  slow.open()
  await dropped
  await until(() => log.length === 3)
  await pause(40)
  assert.deepEqual(log.toSorted(), ['a1', 'c1', 'c2'])

  // The partition may come back later.
  add('a3', 0)
  await until(() => log.length === 4)
  assert.equal(log[3], 'a3')
  assert.equal(lanes.size, 0)
})

test('lanes: work of a dropped partition that ends late starts nothing', async () => {
  const lanes = createLanes(1, 5)
  const slow = gate()
  const log: string[] = []
  const add = (name: string, run: () => Promise<void>) =>
    lanes.add({
      partition: 0,
      key: 'k',
      run() {
        log.push(name)
        return run()
      },
    })
  add('old 1', () => slow.opened.then(() => Promise.reject(new Error('late'))))
  add('old 2', async () => {})
  await until(() => log.length === 1)
  const dropped = lanes.drop(0)
  add('new 1', async () => {})
  slow.open()
  await dropped
  await until(() => log.length === 2)
  await pause(30)
  assert.deepEqual(log, ['old 1', 'new 1'])
})

test('lanes: stop also waits for work of a partition that was dropped before', async () => {
  const lanes = createLanes(1)
  const slow = gate()
  lanes.add({ partition: 0, key: 'k', run: () => slow.opened })
  void lanes.drop(0)
  let isStopped = false
  const stopped = lanes.stop().then(() => {
    isStopped = true
  })
  await pause(10)
  assert.equal(isStopped, false)
  slow.open()
  await stopped
})

test('lanes: stop does not wait for the next try, and nothing runs after it', async () => {
  const lanes = createLanes(2, 60_000)
  const log: string[] = []
  const add = (name: string, key: string, run: () => Promise<void>) =>
    lanes.add({
      partition: 0,
      key,
      run() {
        log.push(name)
        return run()
      },
    })
  add('a1', 'a', () => Promise.reject(new Error('later')))
  add('a2', 'a', async () => {})
  add('b1', 'b', () => pause(30))
  for (let i = 0; i < 1_000; i++) add('b2', 'b', async () => {})
  await pause(10)
  const start = performance.now()
  await lanes.stop()
  assert.ok(performance.now() - start < 1_000)
  add('c1', 'c', async () => {})
  await pause(20)
  assert.deepEqual(log, ['a1', 'b1'])
  assert.equal(lanes.size, 0)
})
