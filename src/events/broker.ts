/** Resolves when the work is done. Rejects to get the message again after a wait. */
export type MessageHandler = (message: string, deliveries: number) => Promise<void>

/** Waits for running work, then stops. */
export type Stop = () => Promise<void>

/** What a broker may need to know about a message without reading it. */
export interface BrokerMessage {
  /** The event id. Unique inside a topic only: a dead letter keeps the id of its event. */
  readonly id: string
  /** Messages with the same key stay in order, where the broker supports it. */
  readonly key?: string
  /** An open database transaction. A broker that cannot use it has to throw. */
  readonly tx?: unknown
}

/** What a message system has to provide. Delivery is "at least once". */
export interface Broker {
  /**
   * Each app calls it once, before it subscribes, with every topic it reads and their dead letters,
   * which are named `<event>.dead.<consumer>`. Apps can share a broker, so a second call is safe.
   */
  start?(topics: readonly string[]): Promise<void>
  publish(topic: string, message: string, options: BrokerMessage): Promise<void>
  /** Every group gets every message. In a group, each message goes to one process. */
  subscribe(
    topic: string,
    group: string,
    concurrency: number,
    handle: MessageHandler,
  ): Promise<Stop>
  /** Has to end, also without a connection. After one that hangs, the next waits 20 seconds. */
  ready(): Promise<boolean>
  /**
   * Each app calls it when it stops, also when `start` never ran. The first call ends the broker
   * for every app that shares it, so stop those apps together.
   */
  close(): Promise<void>
}

/** For brokers that send at once. Silence would look like safety. */
export function refuseTransaction(broker: string, options: BrokerMessage | undefined) {
  if (options?.tx === undefined) return
  throw new Error(
    `${broker} sends at once, so it cannot use "tx". Publish after the commit, without "tx"`,
  )
}
