export interface Offsets {
  start(offset: bigint): void
  /** The next offset to commit, or null while an earlier one still runs. */
  done(offset: bigint): bigint | null
  /** Offsets that are not committed yet, finished or not. */
  readonly waiting: number
}

/** Kafka only knows "read up to here", so one partition commits what is finished without a gap. */
export function createOffsets(): Offsets {
  // In the order of arrival. The numbers have gaps when a topic is compacted.
  const isDone = new Map<bigint, boolean>()
  return {
    start(offset) {
      isDone.set(offset, false)
    },
    done(offset) {
      if (!isDone.has(offset)) return null
      isDone.set(offset, true)
      let next: bigint | null = null
      for (const [first, isFinished] of isDone) {
        if (!isFinished) break
        isDone.delete(first)
        next = first + 1n
      }
      return next
    },
    get waiting() {
      return isDone.size
    },
  }
}
