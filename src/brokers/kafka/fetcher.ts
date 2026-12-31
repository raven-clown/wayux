import {
  type ConnectionPool,
  type Consumer,
  findErrorBy,
  ListOffsetTimestamps,
  ResponseError,
} from '@platformatic/kafka'
import { sleep } from '../../base/promise.ts'
import type { Partition } from './partition.ts'

export interface Fetcher {
  /** So many partitions belong to this process. Some of them may not be here yet. */
  expect(count: number): void
  add(partition: Partition): void
  /** Stops reading it. */
  remove(number: number): void
  /** Call it when a partition can read again. */
  wake(): void
  stop(): void
}

export interface FetcherOptions {
  readonly consumer: Consumer
  /** A long read holds back all else on its connection, so commits need another one. */
  readonly pool: ConnectionPool
  readonly topic: string
}

const LONG_WAIT = 500
/** While a partition is not in the request. It should not wait long for the others. */
const SHORT_WAIT = 50
const RETRY_DELAY = 500
const REST = 2_000
const MAX_BYTES = 1_048_576
const OFFSET_OUT_OF_RANGE = 1
const NO_LEADER = -1

/** Reads with one loop per Kafka node. A partition without room is left out of the request. */
export function createFetcher({ consumer, pool, topic }: FetcherOptions): Fetcher {
  const partitions = new Map<number, Partition>()
  const nodes = new Set<number>()
  /** A second answer for a partition would replace events of the first one that have not run. */
  const reading = new Set<Partition>()
  /** Kafka could not read them. */
  const resting = new Set<Partition>()
  let wakeUps: (() => void)[] = []
  let expected = 0
  let isOpen = true

  const wake = () => {
    for (const resolve of wakeUps) resolve()
    wakeUps = []
  }

  const startLoop = (node: number) => {
    if (nodes.has(node)) return
    nodes.add(node)
    void readFrom(node)
  }

  const readFrom = async (node: number) => {
    let hasWork = true
    while (isOpen && hasWork) {
      try {
        hasWork = await readOnce(node)
      } catch {
        if (isOpen) await sleep(RETRY_DELAY)
      }
    }
  }

  /** False when this node has nothing for us any more. */
  const readOnce = async (node: number): Promise<boolean> => {
    const { topics } = await consumer.metadata({ topics: [topic] })
    const found = topics.get(topic)!
    const leaderOf = ({ number }: Partition) => found.partitions[number]?.leader ?? NO_LEADER
    const all = [...partitions.values()]
    for (const each of all) startLoop(leaderOf(each))
    const mine = all.filter((each) => leaderOf(each) === node)
    if (!mine.length) {
      nodes.delete(node)
      return false
    }
    // The loop of the old leader may still wait for an answer about a partition that moved.
    const isFree = (each: Partition) => !reading.has(each) && !resting.has(each)
    const hungry = mine.filter((each) => each.canRead && isFree(each))
    if (!hungry.length) {
      await new Promise<void>((resolve) => wakeUps.push(resolve))
      return true
    }
    const isComplete = hungry.length === mine.length && partitions.size === expected
    const wait = isComplete ? LONG_WAIT : SHORT_WAIT
    const start = Date.now()
    const hasRecords = await read(hungry, {
      node,
      connectionPool: pool,
      maxWaitTime: wait,
      topics: [{ topicId: found.id, partitions: hungry.map(toRequest) }],
    })
    // The client answers at once with nothing when a partition moved. Do not ask in a tight loop.
    if (!hasRecords) await sleep(Math.max(0, start + wait - Date.now()))
    return true
  }

  const read = async (asked: readonly Partition[], request: FetchRequest): Promise<boolean> => {
    for (const each of asked) reading.add(each)
    try {
      return deliver(await consumer.fetch(request), asked)
    } catch (error) {
      // One bad partition spoils the whole answer, so the next requests leave it out for a while.
      const bad = findBad(error)
      if (!bad.length) throw error
      await Promise.all(bad.map((each) => recover(each, asked)))
      return false
    } finally {
      for (const each of asked) reading.delete(each)
      wake()
    }
  }

  const recover = async (answer: Answer, asked: readonly Partition[]) => {
    const partition = asked.find((each) => each.number === answer.partitionIndex)
    if (!partition) return
    if (answer.errorCode === OFFSET_OUT_OF_RANGE) {
      // Kafka deletes old events, also some that nobody has read.
      partition.moveTo(await findFirstOffset(consumer, topic, partition.number))
    } else void rest(partition)
  }

  const rest = async (partition: Partition) => {
    resting.add(partition)
    await sleep(REST)
    resting.delete(partition)
    wake()
  }

  const remove = (number: number) => {
    partitions.get(number)?.close()
    partitions.delete(number)
    wake()
  }

  return {
    expect(count) {
      expected = count
    },
    add(partition) {
      partitions.set(partition.number, partition)
      wake()
      // It finds the leader, starts the loop for it and ends.
      startLoop(NO_LEADER)
    },
    remove,
    wake,
    stop() {
      isOpen = false
      for (const number of partitions.keys()) remove(number)
      wake()
    },
  }
}

export async function findFirstOffset(consumer: Consumer, topic: string, number: number) {
  const partitions = { [topic]: [number] }
  const timestamp = ListOffsetTimestamps.EARLIEST
  const found = await consumer.listOffsets({ topics: [topic], partitions, timestamp })
  return found.get(topic)![number]!
}

const toRequest = ({ number, position }: Partition) => ({
  partition: number,
  fetchOffset: position,
  // We do not track the epochs, and -1 says so.
  currentLeaderEpoch: -1,
  lastFetchedEpoch: -1,
  partitionMaxBytes: MAX_BYTES,
})

type FetchRequest = Parameters<Consumer['fetch']>[0]
type FetchResponse = Awaited<ReturnType<Consumer['fetch']>>
/** What Kafka says about one partition. */
type Answer = FetchResponse['responses'][number]['partitions'][number]

function deliver(reply: FetchResponse, asked: readonly Partition[]): boolean {
  let hasRecords = false
  for (const { partitionIndex, records } of listAnswers(reply)) {
    if (!records?.length) continue
    hasRecords = true
    asked.find((each) => each.number === partitionIndex)?.take(records)
  }
  return hasRecords
}

function findBad(error: unknown): Answer[] {
  if (!(error instanceof Error)) return []
  const refused = findErrorBy(error, 'code', ResponseError.code) as {
    response?: FetchResponse
  } | null
  return refused?.response ? listAnswers(refused.response).filter((each) => each.errorCode) : []
}

const listAnswers = (reply: FetchResponse) => reply.responses.flatMap((each) => each.partitions)
