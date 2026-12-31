import { sleep } from '../../base/promise.ts'

export interface Commits {
  add(partition: number, offset: bigint): void
  /** Keeps what is added until `resume`. Waits for the request under way. */
  pause(): Promise<void>
  resume(): void
  /**
   * Stores what is left of a partition, also during a pause.
   * Tries only once, because another process waits for it.
   */
  finish(partition: number): Promise<void>
  /** Hands back what is left of a partition, and does not store it. */
  take(partition: number): bigint | undefined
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
  let request: Promise<void> | null = null
  let isOpen = true
  let isPaused = false
  let goOn = () => {}

  const storeAll = async () => {
    while (latest.size) {
      if (isPaused) {
        await new Promise<void>((resolve) => {
          goOn = resolve
        })
        continue
      }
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
    request = store(batch)
    await request
    for (const [partition, offset] of batch) {
      if (latest.get(partition) === offset) latest.delete(partition)
    }
  }

  const take = (partition: number) => {
    const offset = latest.get(partition)
    latest.delete(partition)
    return offset
  }

  return {
    add(partition, offset) {
      latest.set(partition, offset)
      storing ??= storeAll()
    },
    async pause() {
      isPaused = true
      await request?.catch(() => {})
    },
    resume() {
      isPaused = false
      goOn()
    },
    async finish(partition) {
      const offset = take(partition)
      if (offset !== undefined) await store([[partition, offset]]).catch(() => {})
    },
    take,
    async stop() {
      isOpen = false
      await storing
    },
  }
}
