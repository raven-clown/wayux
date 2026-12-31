// Sends and handles 100,000 events of 1 KB, with Wayu and with the client library alone.
//   npm run build && node benchmarks/events.mjs kafka
//   npm run build && node benchmarks/events.mjs redis
import { execFileSync } from 'node:child_process'
import { createApp, createBus, defineModule, event, on, t } from 'wayux'

const EVENTS = 100_000
const KEYS = 100
/** Events on their way at once, as in a busy server. */
const WINDOW = 500
/** On Redis, a process holds no more than this. It is the `concurrency` of a consumer. */
const HOLD = Number(process.env.HOLD ?? 10)
const ROUNDS = 3

const text = 'x'.repeat(900)
const Paid = event('paid', { key: t.string(), n: t.int(), text: t.string() }, { key: 'key' })
const dataOf = (n) => ({ key: `k${n % KEYS}`, n, text })

const [name, program, prefix] = process.argv.slice(2)
const system = { kafka: onKafka, redis: onRedis }[name]
if (!system) throw new Error('Say "kafka" or "redis"')
if (program) console.log(JSON.stringify(await runOnce()))
else await compare()

/** Each run is a process of its own. They take turns, and the middle one counts. */
async function compare() {
  const runs = { wayu: [], client: [] }
  for (let round = 0; round < ROUNDS; round++) {
    for (const each of round % 2 ? ['client', 'wayu'] : ['wayu', 'client']) {
      const args = [import.meta.filename, name, each, `bench-${crypto.randomUUID()}.`]
      runs[each].push(JSON.parse(execFileSync(process.execPath, args, { encoding: 'utf8' })))
    }
  }
  const middle = (each, what) => runs[each].map((run) => run[what]).sort((a, b) => a - b)[1]
  const rows = ['publish', 'handle'].map((what) => {
    const [wayu, client] = [middle('wayu', what), middle('client', what)]
    const difference = `${Math.round((wayu / client - 1) * 100)}%`
    return { [name]: what, 'wayux/s': Math.round(wayu), 'client/s': Math.round(client), difference }
  })
  console.table(rows)
  const alone = await timeWithoutBroker()
  const [publish, handle] = [alone.publish, alone.handle].map((time) => time.toFixed(1))
  console.log(`Without a broker, in microseconds: ${publish} to publish, ${handle} to handle`)
}

async function runOnce() {
  const { wayu, client, cleanUp } = await system()
  const { publish, handle, close } = await (program === 'wayu' ? asApp(wayu) : client())
  // The first requests of a process are slow in both.
  await publish(2_000)
  const start = performance.now()
  await publish(EVENTS)
  const published = performance.now()
  const seconds = await timeHandling(handle, EVENTS + 2_000)
  await close()
  await cleanUp()
  return { publish: (EVENTS / (published - start)) * 1000, handle: EVENTS / seconds }
}

/** From the first event to the last, so joining a group does not count. */
async function timeHandling(handle, count) {
  let seen = 0
  let first = 0
  await new Promise((resolve) => {
    handle(() => {
      if (seen++ === 0) first = performance.now()
      if (seen === count) resolve()
    })
  })
  return ((performance.now() - first) / 1000) * (EVENTS / count)
}

async function asApp(broker) {
  const bus = createBus(broker)
  let app
  return {
    async publish(count) {
      for (let from = 0; from < count; from += WINDOW) {
        const window = Array.from({ length: WINDOW }, (_, n) => bus.publish(Paid, dataOf(from + n)))
        await Promise.all(window)
      }
    },
    async handle(onEvent) {
      const consumers = [on(Paid, { concurrency: HOLD }, onEvent)]
      app = createApp({ bus, modules: [defineModule('bench', { consumers })] })
      await app.start()
    },
    close: () => app.stop(),
  }
}

async function onKafka() {
  const { Admin, Consumer, compatibilityPartitioner, Producer } = await import('@platformatic/kafka')
  const { kafkaBroker } = await import('wayux/kafka')
  const servers = process.env.KAFKA_SERVERS
  const options = { clientId: 'bench', bootstrapBrokers: servers.split(',') }
  const topic = `${prefix}paid`
  const admin = new Admin(options)
  const topics = [topic, `${topic}.dead.bench`]
  await admin.createTopics({ topics, partitions: 6, replicas: 1 })
  const client = async () => {
    const producer = new Producer({ ...options, partitioner: compatibilityPartitioner })
    const consumer = new Consumer({ ...options, groupId: `${prefix}bench`, autocommit: false })
    return {
      async publish(count) {
        for (let from = 0; from < count; from += WINDOW) {
          const messages = Array.from({ length: WINDOW }, (_, n) => {
            const data = dataOf(from + n)
            return { topic, key: Buffer.from(data.key), value: Buffer.from(JSON.stringify(data)) }
          })
          await producer.send({ messages })
        }
      },
      async handle(onEvent) {
        const stream = await consumer.consume({ topics: [topic], mode: 'earliest' })
        const done = new Map()
        let handled = 0
        for await (const message of stream) {
          await onEvent(JSON.parse(message.value.toString()))
          done.set(message.partition, message.offset + 1n)
          if (++handled % WINDOW) continue
          const offsets = [...done].map(([partition, offset]) => ({
            topic,
            partition,
            offset,
            leaderEpoch: -1,
          }))
          await consumer.commit({ offsets })
        }
      },
      async close() {
        await consumer.close(true)
        await producer.close()
      },
    }
  }
  const cleanUp = async () => {
    await admin.deleteTopics({ topics })
    await admin.close()
  }
  return { wayu: program === 'wayu' && kafkaBroker(servers, { prefix }), client, cleanUp }
}

async function onRedis() {
  const { Redis } = await import('ioredis')
  const { redisBroker } = await import('wayux/redis')
  const redis = new Redis(process.env.REDIS_URL)
  const key = `${prefix}paid`
  const client = async () => {
    const reader = redis.duplicate()
    let isOpen = true
    return {
      async publish(count) {
        for (let from = 0; from < count; from += WINDOW) {
          const window = Array.from({ length: WINDOW }, (_, n) =>
            redis.xadd(key, 'MAXLEN', '~', 1_000_000, '*', 'm', JSON.stringify(dataOf(from + n))),
          )
          await Promise.all(window)
        }
      },
      async handle(onEvent) {
        await redis.xgroup('CREATE', key, 'bench', '0', 'MKSTREAM')
        while (isOpen) {
          const args = ['GROUP', 'bench', 'me', 'COUNT', HOLD, 'BLOCK', 1_000, 'STREAMS', key, '>']
          const entries = (await reader.xreadgroup(...args).catch(() => null))?.[0][1] ?? []
          for (const [, fields] of entries) await onEvent(JSON.parse(fields[1]))
          if (entries.length) await redis.xack(key, 'bench', ...entries.map(([id]) => id))
        }
      },
      async close() {
        isOpen = false
        reader.disconnect()
      },
    }
  }
  const cleanUp = async () => {
    const cleaner = new Redis(process.env.REDIS_URL)
    await cleaner.del(key, `${key}.dead.bench`)
    cleaner.disconnect()
    redis.disconnect()
  }
  return { wayu: program === 'wayu' && redisBroker(redis, { prefix }), client, cleanUp }
}

/** Microseconds for each event with a broker that does nothing: checks, copies, id and trace. */
async function timeWithoutBroker() {
  let last = ''
  let handle = async () => {}
  const bus = createBus({
    publish: async (_topic, message) => {
      last = message
    },
    subscribe: async (_topic, _group, _concurrency, take) => {
      handle = take
      return async () => {}
    },
    ready: async () => true,
    close: async () => {},
  })
  const consumers = [on(Paid, () => {})]
  const app = createApp({ bus, modules: [defineModule('bench', { consumers })] })
  await app.start()
  const time = async (work) => {
    for (let n = 0; n < 20_000; n++) await work(n)
    const start = performance.now()
    for (let n = 0; n < EVENTS; n++) await work(n)
    return ((performance.now() - start) / EVENTS) * 1000
  }
  const publish = await time((n) => bus.publish(Paid, dataOf(n)))
  return { publish, handle: await time(() => handle(last, 1)) }
}
