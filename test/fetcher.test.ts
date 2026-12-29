// What needs several Kafka nodes, or a broken partition. The Kafka client here is a fake.
import assert from 'node:assert/strict'
import { type TestContext, test } from 'node:test'
import { ResponseError } from '@platformatic/kafka'
import { createFetcher } from '../src/brokers/kafka/fetcher.ts'
import { createLanes } from '../src/brokers/kafka/lanes.ts'
import { openPartition } from '../src/brokers/kafka/partition.ts'
import { until } from './support/until.ts'

type Asked = { partition: number; fetchOffset: bigint }[]
type Answer = { partitionIndex: number; errorCode?: number; records?: unknown[] }[]

const FETCH = 1
const CORRUPT_MESSAGE = 2
const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

const batch = (from: number, to: number) => ({
  firstOffset: BigInt(from),
  lastOffsetDelta: to - from - 1,
  attributes: 0,
  records: Array.from({ length: to - from }, (_, n) => ({
    offsetDelta: n,
    key: null,
    value: Buffer.from(`${from + n}`),
  })),
})

/** Reads two partitions. `leaders` says which node has each. */
function read(
  t: TestContext,
  leaders: number[],
  answer: (node: number, asked: Asked) => Promise<Answer>,
) {
  const seen: Set<string>[] = [new Set(), new Set()]
  const committed = [0n, 0n]
  const consumer: any = {
    metadata: async () => ({
      topics: new Map([['work', { id: 'id', partitions: leaders.map((leader) => ({ leader })) }]]),
    }),
    async fetch({ node, topics }: { node: number; topics: [{ partitions: Asked }] }) {
      const partitions = await answer(node, topics[0].partitions)
      const response = { responses: [{ partitions }] }
      const bad = partitions.filter(({ errorCode }) => errorCode)
      if (!bad.length) return response
      const errors = bad.map(({ partitionIndex, errorCode }) => [partitionIndex, [errorCode, null]])
      throw new ResponseError(FETCH, 17, Object.fromEntries(errors), response)
    },
  }
  const lanes = createLanes(10)
  const fetcher = createFetcher({ consumer, pool: {} as any, topic: 'work' })
  t.after(() => fetcher.stop())
  fetcher.expect(2)
  const start = (handle: (message: string) => Promise<void>, numbers = [0, 1]) => {
    for (const number of numbers) {
      const options = {
        lanes,
        handle: async (message: string) => {
          seen[number]!.add(message)
          await handle(message)
        },
        commit: (offset: bigint) => {
          committed[number] = offset
        },
        onRoom: fetcher.wake,
      }
      fetcher.add(openPartition(number, 0n, options))
    }
  }
  return { start, seen, committed }
}

test('fetcher: a partition that moves during a read loses no event', async (t) => {
  const leaders = [1, 2]
  const end = 1600
  let open = () => {}
  const opened = new Promise<void>((resolve) => {
    open = resolve
  })
  const { start, seen, committed } = read(t, leaders, async (node, asked) => {
    const mine = asked.find(({ partition }) => partition === 0)
    const from = Number(mine?.fetchOffset ?? end)
    // The old leader answers last.
    await pause(node === 1 ? 900 : 20)
    return from < end ? [{ partitionIndex: 0, records: [batch(from, end)] }] : []
  })
  start(async (message) => {
    if (message === '0') await opened
  })
  await pause(50)
  leaders[0] = 2
  await pause(1100)
  open()
  await until(() => committed[0] === BigInt(end))
  assert.equal(seen[0]!.size, end)
})

test('fetcher: a partition that cannot be read does not stop the others', async (t) => {
  const { start, seen } = read(t, [1, 1], async (_node, asked) => {
    await pause(10)
    const isBad = asked.some(({ partition }) => partition === 0)
    const from = Number(asked.find(({ partition }) => partition === 1)?.fetchOffset ?? 3)
    // In an answer with an error, the client leaves in what a transaction has cancelled.
    const records = isBad ? [batch(100, 101)] : from < 3 && [batch(from, from + 1)]
    return [
      ...(isBad ? [{ partitionIndex: 0, errorCode: CORRUPT_MESSAGE }] : []),
      { partitionIndex: 1, errorCode: 0, ...(records && { records }) },
    ]
  })
  start(async () => {})
  await until(() => seen[1]!.size === 3)
  assert.deepEqual([...seen[1]!], ['0', '1', '2'])
})

test('fetcher: a new partition does not wait for room in another one', async (t) => {
  const { start, seen } = read(t, [1, 1], async (_node, asked) => {
    await pause(10)
    return asked
      .filter(({ fetchOffset }) => fetchOffset === 0n)
      .map(({ partition }) => ({ partitionIndex: partition, records: [batch(0, 1600)] }))
  })
  start(
    async (message) => {
      if (message === '0') await new Promise(() => {})
    },
    [0],
  )
  await until(() => seen[0]!.size === 1000)
  await pause(100)
  start(async () => {}, [1])
  await until(() => seen[1]!.size > 0)
})
