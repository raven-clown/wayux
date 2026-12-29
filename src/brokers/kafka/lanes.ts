export interface Work {
  readonly partition: number
  readonly key: string | undefined
  /** Rejects to run again after a wait. */
  run(deliveries: number): Promise<void>
}

export interface Lanes {
  add(work: Work): void
  /** Waits for the running work of a partition, and forgets the rest of it. */
  drop(partition: number): Promise<void>
  /** Drops every partition. Work that is added later never runs. */
  stop(): Promise<void>
  /** Keys that have work. */
  readonly size: number
}

const MAX_WAIT = 60_000

/** Runs work with the same key one by one, and up to `concurrency` keys at once. */
export function createLanes(concurrency: number, firstWait = 500): Lanes {
  const lanes = new Map<unknown, Lane>()
  const running = new Map<Lane, Promise<void>>()
  let ready: Lane[] = []
  let isOpen = true

  const fill = () => {
    while (running.size < concurrency && ready.length) runFirst(ready.shift()!)
  }

  const runFirst = (lane: Lane) => {
    const job = lane.queue[0]!.run(++lane.deliveries).then(
      () => {
        lane.queue.shift()
        lane.deliveries = 0
        end(lane, 0)
      },
      () => end(lane, Math.min(firstWait * 2 ** (lane.deliveries - 1), MAX_WAIT)),
    )
    running.set(lane, job)
  }

  const end = (lane: Lane, wait: number) => {
    running.delete(lane)
    if (lane.isDropped) return fill()
    if (!lane.queue.length) lanes.delete(lane.id)
    else if (wait) lane.timer = setTimeout(() => queueUp(lane), wait)
    else ready.push(lane)
    fill()
  }

  const queueUp = (lane: Lane) => {
    ready.push(lane)
    fill()
  }

  const dropWhere = async (matches: (lane: Lane) => boolean) => {
    for (const lane of [...lanes.values()].filter(matches)) {
      lane.isDropped = true
      clearTimeout(lane.timer)
      lanes.delete(lane.id)
    }
    ready = ready.filter((lane) => !lane.isDropped)
    // Also what an earlier drop still waits for.
    await Promise.all([...running].filter(([lane]) => matches(lane)).map(([, job]) => job))
  }

  return {
    add(work) {
      if (!isOpen) return
      // Without a key, nothing has to wait for it.
      const id = work.key === undefined ? work : `${work.partition}:${work.key}`
      const lane = lanes.get(id)
      if (lane) return void lane.queue.push(work)
      const created: Lane = { id, partition: work.partition, queue: [work], deliveries: 0 }
      lanes.set(id, created)
      queueUp(created)
    },
    drop: (partition) => dropWhere((lane) => lane.partition === partition),
    stop() {
      isOpen = false
      return dropWhere(() => true)
    },
    get size() {
      return lanes.size
    },
  }
}

interface Lane {
  readonly id: unknown
  readonly partition: number
  readonly queue: Work[]
  /** Runs of the first piece of work. */
  deliveries: number
  timer?: ReturnType<typeof setTimeout>
  isDropped?: boolean
}
