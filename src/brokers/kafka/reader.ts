import { type BaseOptions, ConnectionPool, Consumer } from '@platformatic/kafka'
import { sleep } from '../../base/promise.ts'
import type { MessageHandler, Stop } from '../../events/broker.ts'
import { createCommits } from './commits.ts'
import { createFetcher, findFirstOffset } from './fetcher.ts'
import { createLanes } from './lanes.ts'
import { openPartition } from './partition.ts'

export interface ReaderOptions {
  readonly client: BaseOptions
  readonly topic: string
  readonly group: string
}

const RETRY_DELAY = 500
const REJOIN_DELAY = 5_000
/** Leaving waits behind a join, and a join can wait a minute for a process that was killed. */
const LEAVE_TIMEOUT = 5_000
const NO_EPOCH = -1

/** `stop` also works before `joined`. */
export interface Reader {
  readonly joined: Promise<unknown>
  readonly stop: Stop
}

/** Joins the group and reads the partitions that Kafka gives to this process. */
export function readTopic(
  { client, topic, group }: ReaderOptions,
  concurrency: number,
  handle: MessageHandler,
): Reader {
  const consumer = new Consumer({
    ...client,
    groupId: group,
    autocommit: false,
    groupLostRejoinDelay: REJOIN_DELAY,
    leaveGroupTimeout: LEAVE_TIMEOUT,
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
  let owned = new Set<number>()
  let round = 0
  let stopping: Promise<void> | null = null

  /** Starts every partition again, because another process may have had it for a while. */
  const assign = () => {
    const before = owned
    owned = new Set(consumer.assignments?.flatMap(({ partitions }) => partitions))
    round++
    fetcher.expect(owned.size)
    for (const number of before) {
      if (owned.has(number)) continue
      commits.forget(number)
      void lanes.drop(number)
    }
    for (const number of owned) void open(number, round)
  }

  const open = async (number: number, openedIn: number) => {
    const isCurrent = () => !stopping && openedIn === round
    // What still runs may finish, so it does not have to run again.
    await lanes.drop(number)
    while (isCurrent()) {
      try {
        const start = await findStart(number)
        if (!isCurrent()) return
        const commit = (offset: bigint) => {
          if (owned.has(number)) commits.add(number, offset)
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
    let start = first
    for (const known of [stored.get(topic)?.[number], commits.waiting(number)]) {
      if (known !== undefined && known > start) start = known
    }
    return start
  }

  const stop = async () => {
    fetcher.stop()
    await lanes.stop()
    await commits.stop()
    // First the pool, or its last read waits for another try.
    await pool.close()
    // When this fails, Kafka gives the partitions to others at the end of the session.
    await consumer.close(true).catch(() => {})
  }

  // The client reports here what it tries again. Without a listener it would end the process.
  consumer.on('error', () => {})
  consumer.on('consumer:group:join', assign)
  consumer.topics.track(topic)
  return {
    joined: consumer.joinGroup({}),
    stop() {
      stopping ??= stop()
      return stopping
    },
  }
}
