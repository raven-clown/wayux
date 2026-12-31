import {
  type BaseOptions,
  compatibilityPartitioner,
  findErrorBy,
  type MessageToProduce,
  Producer,
  stringSerializers,
} from '@platformatic/kafka'

type Message = MessageToProduce<string, string, string, string>

export interface Publisher {
  /** Resolves when all replicas have the message. */
  send(message: Message): Promise<void>
  /** Sends what is waiting first. */
  close(): Promise<void>
}

interface Outgoing {
  readonly message: Message
  resolve(): void
  reject(error: unknown): void
}

/** By default Kafka takes 1 MB for one partition. The rest is for what Kafka adds. */
const MAX_BYTES = 900_000
const BYTES_PER_MESSAGE = 100
const ALL_REPLICAS = -1
const REFUSALS = ['MESSAGE_TOO_LARGE', 'RECORD_LIST_TOO_LARGE', 'INVALID_RECORD']

/**
 * Messages that arrive during a request leave together in the next one, so no timer is needed.
 * Every topic has a queue of its own, so a topic with a problem does not hold up the others.
 */
export function createPublisher(client: BaseOptions): Publisher {
  const serializers = stringSerializers
  const producer = new Producer({ ...client, acks: ALL_REPLICAS, partitioner, serializers })
  const queues = new Map<string, Outgoing[]>()
  const sending = new Map<string, Promise<void>>()

  const sendAll = async (topic: string, queue: Outgoing[]) => {
    // Or the first of many that are published at once would leave alone.
    await new Promise((resolve) => setImmediate(resolve))
    while (queue.length) await sendBatch(queue.splice(0, countBatch(queue)))
    sending.delete(topic)
  }

  const sendBatch = async (batch: Outgoing[]) => {
    const error = await trySend(batch)
    if (batch.length > 1 && isAboutOne(error)) return sendOneByOne(batch)
    for (const each of batch) settle(each, error)
  }

  /** Only the bad one fails. Others that Kafka did take from the first request arrive twice. */
  const sendOneByOne = async (batch: Outgoing[]) => {
    let lost: unknown
    for (const each of batch) {
      const error = lost ?? (await trySend([each]))
      settle(each, error)
      // Without a connection, every message would wait for its own timeout.
      if (error && !isAboutOne(error)) lost = error
    }
  }

  const trySend = async (batch: Outgoing[]): Promise<unknown> => {
    try {
      await producer.send({ messages: batch.map(({ message }) => message) })
    } catch (error) {
      return error
    }
  }

  return {
    send: (message) =>
      new Promise((resolve, reject) => {
        const { topic } = message
        const queue = queues.get(topic) ?? []
        queues.set(topic, queue)
        queue.push({ message, resolve, reject })
        if (!sending.has(topic)) sending.set(topic, sendAll(topic, queue))
      }),
    async close() {
      await Promise.all(sending.values())
      await producer.close()
    },
  }
}

const settle = (each: Outgoing, error: unknown) => (error ? each.reject(error) : each.resolve())

/** Kafka refuses the request because of one message in it. */
const isAboutOne = (error: unknown) =>
  error instanceof Error && REFUSALS.some((id) => findErrorBy(error, 'apiId', id))

function countBatch(queue: readonly Outgoing[]): number {
  let bytes = 0
  let count = 0
  for (const { message } of queue) {
    bytes += Buffer.byteLength(message.value!) + Buffer.byteLength(message.key ?? '')
    bytes += BYTES_PER_MESSAGE
    if (bytes > MAX_BYTES && count) break
    count++
  }
  return count
}

/** Puts a key where the Java client does. The client alone would send all others to partition 0. */
const partitioner = (message: Message, key: Buffer | undefined) =>
  key ? compatibilityPartitioner(message, key) : Math.floor(Math.random() * 2 ** 31)
