import { type BaseOptions, ConnectionPool, Consumer } from '@platformatic/kafka'
import { sleep, waitAtMost } from '../../base/promise.ts'
import type { MessageHandler, Stop } from '../../events/broker.ts'
import { createCommits } from './commits.ts'
import { createFetcher, findFirstOffset } from './fetcher.ts'
import { createLanes } from './lanes.ts'
import { openPartition } from './partition.ts'

export interface ReaderOptions {
  readonly client: BaseOptions
  readonly topic: string
  readonly group: string
  /** How long running work may hold up another process, in ms. */
  readonly patience?: number
}

const RETRY_DELAY = 500
const REJOIN_DELAY = 5_000
/** Others take over the work of a silent process after this, as on Redis. */
const SESSION_TIMEOUT = 30_000
/** The answer says that others join or leave. A partition that moves stands still until then. */
const HEARTBEAT = 1_000
/** Half of the session, because the client sends no sign of life while it waits. */
const PATIENCE = SESSION_TIMEOUT / 2
/** Leaving waits behind a join, and a join can wait for a process that was killed. */
const LEAVE_TIMEOUT = 5_000
/** A commit that fails may itself wait for the join. */
const COMMIT_TIMEOUT = 1_000
const NO_EPOCH = -1

/** `stop` also works before `joined`. */
export interface Reader {
  readonly joined: Promise<unknown>
  readonly stop: Stop
}

/** What runs longer than `patience` may end after the partition went to another process. */
interface Held {
  isOurs: boolean
}

/** Joins the group and reads the partitions that Kafka gives to this process. */
export function readTopic(
  { client, topic, group, patience = PATIENCE }: ReaderOptions,
  concurrency: number,
  handle: MessageHandler,
): Reader {
  const consumer = new Consumer({
    ...client,
    groupId: group,
    autocommit: false,
    sessionTimeout: SESSION_TIMEOUT,
    rebalanceTimeout: SESSION_TIMEOUT,
    heartbeatInterval: HEARTBEAT,
    groupLostRejoinDelay: REJOIN_DELAY,
    leaveGroupTimeout: LEAVE_TIMEOUT,
    // The only one that lets a process keep its partitions while others join and leave.
    protocols: [{ name: 'cooperative-sticky', version: 3 }],
    // The client calls it before each join, and joins when it resolves.
    protocolsMetadata: async () => {
      // The client can start a join while another one still waits here.
      leaving = leaving.then(letGo)
      await leaving
      return Buffer.alloc(0)
    },
  })
  const pool = new ConnectionPool(client.clientId, client)
  const fetcher = createFetcher({ consumer, pool, topic })
  const lanes = createLanes(concurrency)
  const commits = createCommits((offsets) =>
    consumer.commit({
      offsets: offsets.map(([partition, offset]) => ({
        topic,
        partition,
        offset,
        leaderEpoch: NO_EPOCH,
      })),
    }),
  )
  const held = new Map<number, Held>()
  /** Where a partition goes on when it comes back after we lost our place in the group. */
  const finished = new Map<number, bigint>()
  let leaving = Promise.resolve()
  let stopping: Promise<void> | null = null

  const listAssigned = () => new Set(consumer.assignments?.flatMap(({ partitions }) => partitions))

  /** The others get these partitions once we join again. */
  const letGo = async () => {
    const assigned = listAssigned()
    const lost = [...held.keys()].filter((number) => !assigned.has(number))
    // Kafka did not hear from us for too long. It now refuses every commit.
    const isExpelled = !assigned.size
    if (isExpelled) void commits.pause()
    await Promise.all(lost.map((number) => release(number, isExpelled)))
    // After a commit that Kafka refuses, the client joins once more, and so do all others.
    if (!isExpelled) await waitAtMost(COMMIT_TIMEOUT, commits.pause())
  }

  const release = async (number: number, isExpelled: boolean) => {
    const mine = held.get(number)!
    held.delete(number)
    fetcher.remove(number)
    await waitAtMost(patience, lanes.drop(number))
    mine.isOurs = false
    if (!isExpelled) return waitAtMost(COMMIT_TIMEOUT, commits.finish(number))
    const offset = commits.take(number)
    if (offset !== undefined) finished.set(number, offset)
  }

  const takeNew = () => {
    commits.resume()
    const assigned = listAssigned()
    fetcher.expect(assigned.size)
    for (const number of finished.keys()) if (!assigned.has(number)) finished.delete(number)
    for (const number of assigned) if (!held.has(number)) void take(number)
  }

  const take = async (number: number) => {
    const mine: Held = { isOurs: true }
    held.set(number, mine)
    // We may have had it before, and what still runs from then would run twice at once.
    await lanes.drop(number)
    while (held.get(number) === mine && !stopping) {
      try {
        let start = await findStart(number)
        if (held.get(number) !== mine || stopping) return
        const own = finished.get(number)
        finished.delete(number)
        // Another process may have had it meanwhile, and went further.
        if (own !== undefined && own > start) {
          start = own
          commits.add(number, own)
        }
        const commit = (offset: bigint) => {
          if (mine.isOurs) commits.add(number, offset)
        }
        const options = { lanes, handle, commit, onRoom: fetcher.wake }
        return fetcher.add(openPartition(number, start, options))
      } catch {
        await sleep(RETRY_DELAY)
      }
    }
  }

  /** A new group starts at the beginning, so events sent before the first deploy are not missed. */
  const findStart = async (number: number) => {
    const topics = [{ topic, partitions: [number] }]
    const [stored, first] = await Promise.all([
      consumer.listCommittedOffsets({ topics }),
      findFirstOffset(consumer, topic, number),
    ])
    const known = stored.get(topic)?.[number]
    return known !== undefined && known > first ? known : first
  }

  const stop = async () => {
    fetcher.stop()
    await waitAtMost(patience, lanes.stop())
    for (const mine of held.values()) mine.isOurs = false
    await waitAtMost(LEAVE_TIMEOUT, commits.stop())
    // First the pool, or its last read waits for another try.
    await pool.close()
    // When this fails, Kafka gives the partitions to others at the end of the session.
    await consumer.close(true).catch(() => {})
  }

  // The client reports here what it tries again. Without a listener it would end the process.
  consumer.on('error', () => {})
  consumer.on('consumer:group:join', takeNew)
  consumer.topics.track(topic)
  return {
    joined: consumer.joinGroup({}),
    stop() {
      stopping ??= stop()
      return stopping
    },
  }
}
