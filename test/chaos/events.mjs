// Kills, stops and adds consumers while 10,000 events are on their way. None may be lost.
//   npm run chaos -- kafka 5      five runs in a row
//   npm run chaos -- redis
// Windows has no SIGTERM, so run it on Linux or macOS, or in a container.
import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { writeSync } from 'node:fs'
import { createInterface } from 'node:readline'
import { createApp, createBus, defineModule, event, on, serve, t } from 'wayux'

const EVENTS = 10_000
const KEYS = 100
const PUBLISH_FOR = 10_000
/** A process that was killed holds its work for 30 seconds. */
const PATIENCE = 90_000

const Counted = event('counted', { key: t.string(), n: t.int() }, { key: 'key' })
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

const brokers = {
  async kafka(prefix) {
    const { kafkaBroker } = await import('wayux/kafka')
    return kafkaBroker(process.env.KAFKA_SERVERS, { prefix, createTopics: true })
  },
  async redis(prefix) {
    const [{ redisBroker }, { Redis }] = await Promise.all([
      import('wayux/redis'),
      import('ioredis'),
    ])
    return redisBroker(new Redis(process.env.REDIS_URL), { prefix })
  },
}
/** Redis does not promise it. */
const keepsOrder = { kafka: true, redis: false }

const [name = 'kafka', runs = '1', prefix] = process.argv.slice(2)
if (prefix) await consume()
else for (let run = 1; run <= Number(runs); run++) await prove(run)

/** One consumer process. A line that is out counts as work that was done. */
async function consume() {
  const app = createApp({
    bus: createBus(await brokers[name](prefix)),
    modules: [
      defineModule('counter', {
        consumers: [
          on(Counted, async ({ key, n }) => {
            // Slow enough that every process always has work when it is killed.
            await sleep(Math.random() * 50)
            writeSync(1, `${performance.timeOrigin + performance.now()} ${key} ${n}\n`)
          }),
        ],
      }),
    ],
  })
  await serve(app, { port: 0 })
  process.send('ready')
}

async function prove(run) {
  const prefix = `chaos-${crypto.randomUUID()}.`
  const done = []
  const problems = []
  const start = () => startConsumer(prefix, { done, problems })
  const [first, second, third] = await Promise.all([start(), start(), start()])
  const bus = createBus(await brokers[name](prefix))
  const began = Date.now()

  const chaos = async () => {
    await sleep(2_000)
    first.kill('SIGKILL')
    await sleep(1_500)
    const fourth = start()
    await sleep(1_500)
    second.kill('SIGTERM')
    const code = await new Promise((resolve) => second.once('exit', resolve))
    assert.equal(code, 0, 'the process with SIGTERM has to exit with 0')
    return [third, await fourth, await start()]
  }
  const [alive] = await Promise.all([chaos(), publishAll(bus)])

  const isComplete = () => new Set(done.map(({ id }) => id)).size === EVENTS
  while (!isComplete() && Date.now() - began < PATIENCE) await sleep(200)
  const took = ((Date.now() - began) / 1000).toFixed(1)
  for (const child of alive) child.kill('SIGTERM')
  await Promise.all(alive.map((child) => new Promise((resolve) => child.once('exit', resolve))))
  await cleanUp(prefix)
  await bus.broker.close()

  const seen = new Set(done.map(({ id }) => id))
  assert.equal(seen.size, EVENTS, `${EVENTS - seen.size} events are lost`)
  if (keepsOrder[name]) checkOrder(done)
  assert.deepEqual(problems, [])
  console.log(`ok   ${name}, run ${run}: ${took} s, ${done.length - EVENTS} events ran twice`)
}

async function startConsumer(prefix, { done, problems }) {
  const child = fork(import.meta.filename, [name, '0', prefix], { silent: true })
  createInterface({ input: child.stdout }).on('line', (line) => {
    const [at, key, n] = line.split(' ')
    done.push({ at: Number(at), key, n: Number(n), id: `${key} ${n}` })
  })
  createInterface({ input: child.stderr }).on('line', (line) => problems.push(line))
  await Promise.race([
    new Promise((resolve) => child.once('message', resolve)),
    new Promise((_, reject) => {
      child.once('exit', () =>
        reject(new Error(`A consumer did not start:\n${problems.join('\n')}`)),
      )
    }),
  ])
  return child
}

/** Each key counts up, and all of them are spread over the whole time. */
async function publishAll(bus) {
  const rounds = EVENTS / KEYS
  for (let n = 0; n < rounds; n++) {
    const keys = Array.from({ length: KEYS }, (_, key) => `k${key}`)
    await Promise.all(keys.map((key) => bus.publish(Counted, { key, n })))
    await sleep(PUBLISH_FOR / rounds)
  }
}

/** The first run of each event counts. A repeat may come later. */
function checkOrder(done) {
  const last = new Map()
  const seen = new Set()
  for (const { key, n, id } of done.toSorted((a, b) => a.at - b.at)) {
    if (seen.has(id)) continue
    seen.add(id)
    assert.ok(n > (last.get(key) ?? -1), `${key}: ${n} ran after ${last.get(key)}`)
    last.set(key, n)
  }
}

async function cleanUp(prefix) {
  if (name === 'redis') {
    const { Redis } = await import('ioredis')
    const redis = new Redis(process.env.REDIS_URL)
    const keys = await redis.keys(`${prefix}*`)
    if (keys.length) await redis.del(keys)
    return redis.disconnect()
  }
  const { Admin } = await import('@platformatic/kafka')
  const bootstrapBrokers = process.env.KAFKA_SERVERS.split(',')
  const admin = new Admin({ clientId: 'chaos', bootstrapBrokers })
  const topics = (await admin.listTopics()).filter((topic) => topic.startsWith(prefix))
  if (topics.length) await admin.deleteTopics({ topics })
  await admin.close()
}
