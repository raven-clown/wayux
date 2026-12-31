import { sleep } from '../base/promise.ts'

export interface Acks {
  add(id: string): void
  /** Done, but the broker may not know it yet. */
  readonly waiting: ReadonlySet<string>
  /** Resolves when nothing waits any more. */
  settle(): Promise<void>
  /** Sends what is left, and gives up when that fails. */
  stop(): Promise<void>
}

const RETRY_DELAY = 500

/** One request at a time. Work that is done meanwhile leaves together in the next one. */
export function createAcks(send: (ids: readonly string[]) => Promise<unknown>): Acks {
  const waiting = new Set<string>()
  let sending: Promise<void> | null = null
  let isOpen = true

  const sendAll = async () => {
    while (waiting.size) {
      const batch = [...waiting]
      try {
        await send(batch)
        for (const id of batch) waiting.delete(id)
      } catch {
        if (!isOpen) break // the work comes back after the next start
        await sleep(RETRY_DELAY)
      }
    }
    sending = null
  }

  return {
    waiting,
    add(id) {
      waiting.add(id)
      sending ??= sendAll()
    },
    async settle() {
      await sending
    },
    async stop() {
      isOpen = false
      await sending
    },
  }
}
