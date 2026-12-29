import { sleep } from '../../base/promise.ts'

export interface Commits {
  add(partition: number, offset: bigint): void
  /** What Kafka may not know yet. */
  waiting(partition: number): bigint | undefined
  /** For a partition that another process has now. */
  forget(partition: number): void
  /** Stores what is left, and gives up when Kafka does not answer. */
  stop(): Promise<void>
}

const RETRY_DELAY = 500

/** One request at a time. Offsets that arrive meanwhile leave together in the next one. */
export function createCommits(
  store: (offsets: readonly [partition: number, offset: bigint][]) => Promise<void>,
): Commits {
  const latest = new Map<number, bigint>()
  let storing: Promise<void> | null = null
  let isOpen = true

  const storeAll = async () => {
    while (latest.size) {
      try {
        await storeOnce([...latest])
      } catch {
        if (!isOpen) break // the events come back after the next start
        await sleep(RETRY_DELAY)
      }
    }
    storing = null
  }

  const storeOnce = async (batch: [number, bigint][]) => {
    await store(batch)
    for (const [partition, offset] of batch) {
      if (latest.get(partition) === offset) latest.delete(partition)
    }
  }

  return {
    add(partition, offset) {
      latest.set(partition, offset)
      storing ??= storeAll()
    },
    waiting: (partition) => latest.get(partition),
    forget: (partition) => void latest.delete(partition),
    async stop() {
      isOpen = false
      await storing
    },
  }
}
