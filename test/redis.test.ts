import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Redis } from 'ioredis'
import { type RedisLike, redisBroker } from '../src/brokers/redis.ts'
import { createApp, createBus, defineModule, on } from '../src/index.ts'
import { contract, Placed } from './support/contract.ts'
import { until } from './support/until.ts'

const url = process.env.REDIS_URL

// An open connection keeps the process alive, so a test that fails has to close it too.
test('events on Redis: same behaviour', { skip: !url }, async (t) => {
  const redis = new Redis(url!)
  t.after(() => redis.disconnect())
  await redis.flushall()
  await contract(
    // An event comes back after the takeover time, and the test does not wait 30 seconds.
    () => redisBroker(new Redis(url!), { takeover: 300 }),
    (g) => redis.xlen(`events:placed.dead.${g}`),
  )
  assert.equal((await redis.xpending('events:placed', 'b'))[0], 0)
})

test('Redis: replicas share work, a dead process is taken over, a slow one is not, a killer event is buried', {
  skip: !url,
}, async (t) => {
  const redis = new Redis(url!)
  t.after(() => redis.disconnect())
  await redis.flushall()
  const bus = createBus(redisBroker(new Redis(url!)))
  t.after(() => bus.broker.close())
  for (let id = 0; id < 20; id++) await bus.publish(Placed, { id })
  // A process read two events and died. The second event has already killed six processes.
  await redis.xgroup('CREATE', 'events:placed', 'w', '0')
  const got = (await redis.call(
    'XREADGROUP',
    'GROUP',
    'w',
    'ghost',
    'COUNT',
    2,
    'STREAMS',
    'events:placed',
    '>',
  )) as any
  const [first, second] = got[0][1].map((e: any) => e[0])
  await redis.call('XCLAIM', 'events:placed', 'w', 'ghost', 0, second, 'RETRYCOUNT', 6)
  assert.ok(first)
  const seen: string[] = []
  const apps = ['x', 'y'].map((who) =>
    createApp({
      onError() {},
      bus: createBus(redisBroker(new Redis(url!), { takeover: 150 })),
      modules: [
        defineModule('w', {
          consumers: [
            on(Placed, { concurrency: 2 }, async (d) => {
              await new Promise((r) => setTimeout(r, d.id === 7 ? 600 : 5))
              seen.push(`${who}${d.id}`)
            }),
          ],
        }),
      ],
    }),
  )
  t.after(() => Promise.all(apps.map((a) => a.stop())))
  await Promise.all(apps.map((a) => a.start()))
  await until(() => seen.length >= 19)
  await new Promise((r) => setTimeout(r, 300))
  assert.deepEqual(
    seen.map((s) => +s.slice(1)).sort((a, b) => a - b),
    [...Array(20).keys()].filter((i) => i !== 1),
  ) // each exactly once, 1 is buried
  assert.equal(new Set(seen.map((s) => s[0])).size, 2)
  assert.equal(await redis.xlen('events:placed.dead.w'), 1)
})

test('Redis: any takeover time works, also an odd one', { skip: !url }, async (t) => {
  const redis = new Redis(url!)
  const bus = createBus(redisBroker(redis, { takeover: 125 }))
  const seen: number[] = []
  const app = createApp({
    bus,
    modules: [defineModule('odd', { consumers: [on(Placed, ({ id }) => void seen.push(id))] })],
  })
  t.after(() => app.stop())
  await redis.flushall()
  await app.start()
  await bus.publish(Placed, { id: 1 })
  await until(() => seen.length === 1, 2000)
})

/** A client whose `XACK` does what the test says. */
function withAck(redis: RedisLike, ack: (send: () => Promise<unknown>) => Promise<unknown>) {
  return {
    call: (command, ...args) => {
      const send = () => redis.call(command, ...args)
      return command === 'XACK' ? ack(send) : send()
    },
    duplicate: () => redis.duplicate(),
    disconnect: () => redis.disconnect(),
  } satisfies RedisLike
}

test('Redis: the next events do not wait for the XACK, and what is done shares one', {
  skip: !url,
}, async (t) => {
  const redis = new Redis(url!)
  await redis.flushall()
  let requests = 0
  const client = withAck(redis, async (send) => {
    requests++
    await new Promise((r) => setTimeout(r, 100))
    return send()
  })
  const broker = redisBroker(client)
  t.after(() => broker.close())
  for (let n = 0; n < 200; n++) await broker.publish('work', `${n}`, { id: `${n}` })
  let seen = 0
  const start = Date.now()
  const stop = await broker.subscribe('work', 'g', 10, async () => {
    seen++
  })
  await until(() => seen === 200)
  assert.ok(Date.now() - start < 1_000, `took ${Date.now() - start} ms`)
  await stop()
  assert.ok(requests < 20, `${requests} requests`)
  assert.equal((await redis.xpending('events:work', 'g'))[0], 0)
})

test('Redis: an XACK that fails is tried again, and the event does not run twice', {
  skip: !url,
}, async (t) => {
  const redis = new Redis(url!)
  await redis.flushall()
  let tries = 0
  const client = withAck(redis, (send) =>
    ++tries < 3 ? Promise.reject(new Error('no connection')) : send(),
  )
  const broker = redisBroker(client, { takeover: 150 })
  t.after(() => broker.close())
  await broker.publish('work', 'x', { id: '1' })
  let seen = 0
  const stop = await broker.subscribe('work', 'g', 10, async () => {
    seen++
  })
  await until(async () => tries === 3 && (await redis.xpending('events:work', 'g'))[0] === 0)
  assert.equal(seen, 1)
  await stop()
})

test('Redis: a stop ends also when every XACK fails', { skip: !url }, async (t) => {
  const redis = new Redis(url!)
  await redis.flushall()
  const client = withAck(redis, () => Promise.reject(new Error('not allowed')))
  const broker = redisBroker(client)
  t.after(() => broker.close())
  const send = (n: number) => broker.publish('work', `${n}`, { id: `${n}` })
  await Promise.all(Array.from({ length: 1_500 }, (_, n) => send(n)))
  let seen = 0
  const stop = await broker.subscribe('work', 'g', 10, async () => {
    seen++
  })
  await until(() => seen >= 1_000)
  const start = Date.now()
  await Promise.race([stop(), new Promise((r) => setTimeout(r, 4_000))])
  assert.ok(Date.now() - start < 3_000, 'the stop did not end')
})
