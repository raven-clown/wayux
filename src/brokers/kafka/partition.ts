import { IS_CONTROL, type RecordsBatch } from '@platformatic/kafka'
import type { MessageHandler } from '../../events/broker.ts'
import type { Lanes } from './lanes.ts'
import { createOffsets } from './offsets.ts'

/** One partition, for as long as this process has it. */
export interface Partition {
  readonly number: number
  /** Where the next read starts. */
  readonly position: bigint
  /** False while the messages of the last read wait for room. */
  readonly canRead: boolean
  /** Takes what was read at `position`. */
  take(batches: readonly RecordsBatch[]): void
  /** Goes on from another place, because Kafka does not have `position`. */
  moveTo(offset: bigint): void
  close(): void
}

export interface PartitionOptions {
  readonly lanes: Lanes
  readonly handle: MessageHandler
  /** Everything before this offset is done. */
  commit(offset: bigint): void
  /** There is room to read again. */
  onRoom(): void
}

/** One slow event would otherwise fill the memory, and a crash would repeat all of them. */
const MAX_UNCOMMITTED = 1_000

export function openPartition(
  number: number,
  start: bigint,
  { lanes, handle, commit, onRoom }: PartitionOptions,
): Partition {
  const offsets = createOffsets()
  let position = start
  let unread: Iterator<Incoming> | null = null
  let isOpen = true

  const fill = () => {
    while (isOpen && unread && offsets.waiting < MAX_UNCOMMITTED) {
      const { value, done } = unread.next()
      if (done) {
        unread = null
        onRoom()
      } else begin(value)
    }
  }

  const begin = ({ offset, key, message }: Incoming) => {
    offsets.start(offset)
    if (message === null) return finish(offset)
    const run = async (deliveries: number) => {
      await handle(message, deliveries)
      finish(offset)
      fill()
    }
    lanes.add({ partition: number, key, run })
  }

  const finish = (offset: bigint) => {
    const next = offsets.done(offset)
    if (next !== null) commit(next)
  }

  return {
    number,
    get position() {
      return position
    },
    get canRead() {
      return unread === null
    },
    take(batches) {
      const last = batches.at(-1)
      if (!isOpen || !last) return
      unread = readBatches(batches, position)
      position = last.firstOffset + BigInt(last.lastOffsetDelta) + 1n
      fill()
    },
    moveTo(offset) {
      position = offset
    },
    close() {
      isOpen = false
    },
  }
}

interface Incoming {
  readonly offset: bigint
  readonly key?: string
  /** Null for a place in the log that holds no event. */
  readonly message: string | null
}

function* readBatches(batches: readonly RecordsBatch[], position: bigint): Generator<Incoming> {
  for (const { firstOffset, lastOffsetDelta, attributes, records } of batches) {
    const last = firstOffset + BigInt(lastOffsetDelta)
    let reached = -1n
    // Kafka writes a control record after each transaction.
    for (const { offsetDelta, key, value } of attributes & IS_CONTROL ? [] : records) {
      const offset = firstOffset + BigInt(offsetDelta)
      // A batch is read as a whole, also when we asked for its middle.
      if (offset < position) continue
      reached = offset
      yield { offset, message: value?.toString() ?? '', ...(key && { key: key.toString() }) }
    }
    if (reached < last && last >= position) yield { offset: last, message: null }
  }
}
