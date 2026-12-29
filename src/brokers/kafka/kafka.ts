import type { ConnectionOptions } from 'node:tls'
import { Admin, type BaseOptions } from '@platformatic/kafka'
import { sleep } from '../../base/promise.ts'
import { type Broker, refuseTransaction, type Stop } from '../../events/broker.ts'
import { createPublisher } from './publisher.ts'
import { readTopic } from './reader.ts'
import { createTopicCheck } from './topics.ts'

export interface KafkaBrokerOptions {
  /** Default: `wayu`. */
  clientId?: string
  /** Goes before every topic name. Default: `events.`. */
  prefix?: string
  /** Creates missing topics at startup. For development. Default: false. */
  createTopics?: boolean
  sasl?: {
    mechanism: 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512'
    username: string
    password: string
  }
  tls?: boolean | ConnectionOptions
}

const PING_TIMEOUT = 1_000

/**
 * Durable events on Kafka: `kafkaBroker('localhost:9092')`. Give more than one server with commas.
 * Keeps events with the same key in order. The group in Kafka is `<consumer>:<topic>`.
 */
export function kafkaBroker(servers: string, options: KafkaBrokerOptions = {}): Broker {
  checkRuntime(process.versions.node)
  const { prefix = 'events.', createTopics = false } = options
  const client = toClientOptions(servers, options)
  const admin = new Admin(client)
  const publisher = createPublisher(client)
  const checkTopics = createTopicCheck(admin, { servers, create: createTopics })
  const publishing = new Set<Promise<void>>()
  const stops = new Set<Stop>()
  let closing: Promise<void> | null = null

  const publish = async (topic: string, message: string, key: string | undefined) => {
    await checkTopics([topic])
    await publisher.send({ topic, value: message, ...(key !== undefined && { key }) })
  }

  const refuseWhenClosed = (task: string) => {
    if (closing) throw new Error(`This Kafka broker is closed, so it cannot ${task}`)
  }

  const close = async () => {
    await Promise.all([...stops].map((stop) => stop()))
    await Promise.allSettled(publishing)
    await publisher.close()
    await admin.close()
  }

  return {
    start: (topics) => checkTopics(topics.map((topic) => prefix + topic)),
    async publish(topic, message, options) {
      refuseTransaction('kafkaBroker', options)
      refuseWhenClosed('publish')
      const job = publish(prefix + topic, message, options.key)
      publishing.add(job)
      await job.finally(() => publishing.delete(job))
    },
    async subscribe(topic, group, concurrency, handle) {
      const name = prefix + topic
      try {
        await checkTopics([name])
        refuseWhenClosed('subscribe')
        // One group per topic, so a new consumer of one event does not interrupt the others.
        const place = { client, topic: name, group: `${group}:${name}` }
        const { joined, stop } = readTopic(place, concurrency, handle)
        stops.add(stop)
        await joined.catch(async (error) => {
          await stop()
          throw error
        })
        refuseWhenClosed('subscribe')
        return stop
      } catch (error) {
        // What fails because of `close` has an error of its own.
        refuseWhenClosed('subscribe')
        throw error
      }
    },
    async ready() {
      const answer = admin.metadata({ topics: [], forceUpdate: true, retries: 0 })
      return Promise.race([answer.then(() => true), sleep(PING_TIMEOUT).then(() => false)])
    },
    close() {
      closing ??= close()
      return closing
    },
  }
}

/** On an older Node the client fails later, with an error that explains nothing. */
function checkRuntime(version: string) {
  const [major, minor] = version.split('.').map(Number) as [number, number]
  if (major > 22 || (major === 22 && minor >= 22)) return
  throw new Error(`wayux/kafka needs Node 22.22 or newer, as its client does. This is ${version}`)
}

function toClientOptions(servers: string, options: KafkaBrokerOptions): BaseOptions {
  const { clientId = 'wayu', sasl, tls } = options
  // A missing environment variable gets past the types.
  const bootstrapBrokers = (servers ?? '').split(',').map((server) => server.trim())
  if (!bootstrapBrokers.every(Boolean)) {
    throw new Error('kafkaBroker needs a server, such as "localhost:9092"')
  }
  return {
    clientId,
    bootstrapBrokers,
    // About 3 seconds in all. A partition that moves to another server is often back in much less.
    retries: 5,
    retryDelay: (_client, _operation, attempt) => 50 * 2 ** attempt,
    ...(sasl && { sasl }),
    ...(tls && { tls: tls === true ? {} : tls }),
  }
}
