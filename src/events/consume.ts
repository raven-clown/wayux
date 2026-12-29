import type { Broker, Stop } from './broker.ts'
import { type Opened, open } from './envelope.ts'
import type { Consumer, ConsumerOptions, EventInfo } from './event.ts'

export interface Observer {
  onError(error: unknown, info: EventInfo): void
  onResult(event: string, consumer: string, result: 'ok' | 'dead'): void
}

const MAX_BACKOFF = 60_000

/** Subscribes one consumer. Adds checks, retries and dead letters to the broker. */
export function consume(
  broker: Broker,
  group: string,
  { event, options, handler }: Consumer,
  observer: Observer,
  closing: AbortSignal,
): Promise<Stop> {
  const { retries = 5, backoff = 200, concurrency = 10 } = options
  const consumer = consumerName(group, options)

  const bury = async (message: string, { info, options }: Opened, error: unknown) => {
    observer.onError(error, info)
    try {
      await broker.publish(deadTopic(event.name, consumer), message, options)
    } catch (cause) {
      const problem = `The dead letter of "${event.name}" cannot be stored, so the event comes back`
      const reason = cause instanceof Error ? cause.message : cause
      observer.onError(new Error(`${problem}: ${reason}`, { cause }), info)
      throw cause
    }
    observer.onResult(event.name, consumer, 'dead')
  }

  /** Waits before the next try. When shutting down, hands the message back instead. */
  const pause = async (attempt: number, error: unknown) => {
    if (closing.aborted) throw error
    await waitOrAbort(backoffFor(attempt, backoff), closing)
    if (closing.aborted) throw error
  }

  const work = async (message: string, first: Opened) => {
    let { data } = first
    for (let attempt = 1; ; attempt++) {
      const info = { ...first.info, attempt }
      try {
        await handler(data, info)
        return observer.onResult(event.name, consumer, 'ok')
      } catch (error) {
        if (attempt > retries) return bury(message, { ...first, info }, error)
        await pause(attempt, error)
      }
      // The last try may have changed its data. A check that fails only now does not count.
      const again = open(event, message)
      if (!again.error) data = again.data
    }
  }

  return broker.subscribe(event.name, consumer, concurrency, async (message, deliveries) => {
    const opened = open(event, message)
    // Trying again cannot fix a message that is not valid.
    if (opened.error) return bury(message, opened, opened.error)
    // A message that never finishes is most likely killing the process.
    if (deliveries > retries + 1) {
      const reason = `Event "${event.name}" was delivered ${deliveries} times and never finished`
      return bury(message, opened, new Error(reason))
    }
    return work(message, opened)
  })
}

/** What a consumer reads, and where it buries what fails. */
export const topicsOf = (group: string, { event, options }: Consumer): string[] => [
  event.name,
  deadTopic(event.name, consumerName(group, options)),
]

const consumerName = (group: string, { name }: ConsumerOptions) =>
  name ? `${group}.${name}` : group
const deadTopic = (topic: string, consumer: string) => `${topic}.dead.${consumer}`

/** Doubles each time. The random part keeps processes from retrying together. */
const backoffFor = (attempt: number, base: number) =>
  Math.min(base * 2 ** (attempt - 1), MAX_BACKOFF) * (0.5 + Math.random() / 2)

/** Ends early when the signal aborts. Leaves no timer and no listener behind. */
const waitOrAbort = (ms: number, signal: AbortSignal) =>
  new Promise<void>((resolve) => {
    const done = () => {
      clearTimeout(timer)
      signal.removeEventListener('abort', done)
      resolve()
    }
    const timer = setTimeout(done, ms)
    signal.addEventListener('abort', done, { once: true })
  })
