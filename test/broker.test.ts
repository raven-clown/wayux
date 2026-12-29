import assert from 'node:assert/strict'
import { test } from 'node:test'
import { redisBroker } from '../src/brokers/redis.ts'
import {
  type Broker,
  type BrokerMessage,
  type Consumer,
  createApp,
  createBus,
  defineModule,
  event,
  memoryBroker,
  on,
  t,
} from '../src/index.ts'
import { until } from './support/until.ts'

/** A memory broker that writes down what it was asked to send. */
function recording() {
  const sent: { topic: string; message: string; options: BrokerMessage }[] = []
  const memory = memoryBroker()
  const broker: Broker = {
    ...memory,
    publish(topic, message, options) {
      sent.push({ topic, message, options })
      // Like the outbox: it uses the transaction itself and does not pass it on.
      const { tx: _, ...rest } = options
      return memory.publish(topic, message, rest)
    },
  }
  return { broker, sent }
}
const appWith = (broker: Broker, consumers: Consumer[]) =>
  createApp({
    bus: createBus(broker),
    onError() {},
    modules: [defineModule('a', { consumers })],
  })

test('the id, the key and the transaction of an event reach the broker', async () => {
  const { broker, sent } = recording()
  const bus = createBus(broker)
  const Paid = event('paid', { order: t.string() }, { key: 'order' })
  const Counted = event('counted', { shop: t.optional(t.int(), 7) }, { key: 'shop' })
  const Seen = event('seen', { id: t.string() })
  const tx = {}
  await bus.publish(Paid, { order: 'o1' }, { id: 'e1', tx })
  await bus.publish(Counted, {}, { id: 'e2' })
  const id = await bus.publish(Seen, { id: 's1' })
  assert.deepEqual(
    sent.map((x) => x.options),
    [{ id: 'e1', key: 'o1', tx }, { id: 'e2', key: '7' }, { id }],
  )
  assert.equal(sent[0]!.options.tx, tx)
  const envelopes = sent.map((x) => JSON.parse(x.message))
  assert.deepEqual(
    envelopes.map((x) => x.partitionkey),
    ['o1', '7', undefined],
  )
})

test('an event without a usable key is refused', async () => {
  const { broker, sent } = recording()
  const bus = createBus(broker)
  const Paid = event('paid', { order: t.string() }, { key: 'order' })
  await assert.rejects(bus.publish(Paid, { order: '' }), /"paid".*"order".*key/)
  const Untyped = event('untyped', { order: t.optional(t.string()) }, { key: 'order' as never })
  await assert.rejects(bus.publish(Untyped, {}), /"untyped".*"order".*key/)
  assert.equal(sent.length, 0)
})

test('a dead letter keeps the id and the key, and an unreadable message gets a new id', async () => {
  const { broker, sent } = recording()
  const Paid = event('paid', { order: t.string() }, { key: 'order' })
  let runs = 0
  const fail = on(Paid, { retries: 0 }, () => {
    runs++
    throw new Error('no')
  })
  const app = appWith(broker, [fail])
  await app.start()
  const deadLetters = () => sent.filter((x) => x.topic === 'paid.dead.a').map((x) => x.options)
  try {
    await createBus(broker).publish(Paid, { order: 'o1' }, { id: 'e1' })
    await until(() => deadLetters().length === 1)
    assert.deepEqual(deadLetters()[0], { id: 'e1', key: 'o1' })

    // Readable, but its data is wrong.
    const wrong = JSON.stringify({ id: 'e2', partitionkey: 'o2', data: { order: 5 } })
    await broker.publish('paid', wrong, { id: 'e2', key: 'o2' })
    await until(() => deadLetters().length === 2)
    assert.deepEqual(deadLetters()[1], { id: 'e2', key: 'o2' })

    // Without an id, nobody can skip work that is already done.
    const noId = JSON.stringify({ data: { order: 'o3' } })
    // JSON rounds it, so two events would share one id.
    const tooLarge = '{"id":7220000000000000001,"data":{"order":"o4"}}'
    const noKey = '{"id":"","partitionkey":{}}'
    for (const message of ['not json', 'null', '{}', noId, tooLarge, noKey]) {
      const before = deadLetters().length
      await broker.publish('paid', message, { id: 'x' })
      await until(() => deadLetters().length === before + 1)
      const { id, ...rest } = deadLetters()[before]!
      assert.match(id, /^[0-9a-f-]{36}$/, message)
      assert.deepEqual(rest, {}, message)
    }
    assert.equal(new Set(deadLetters().map((x) => x.id)).size, 8)
    assert.equal(runs, 1, 'only the first event is good enough for the handler')
  } finally {
    await app.stop()
  }
})

test('an id from another program stays the same on every delivery, also a number', async () => {
  const { broker, sent } = recording()
  const ids: string[] = []
  const errors: string[] = []
  const Paid = event('paid', { order: t.string() }, { key: 'order' })
  let isFull = true
  const app = createApp({
    bus: createBus({
      ...broker,
      async publish(topic, message, options) {
        if (isFull && topic.includes('.dead.')) {
          isFull = false
          throw new Error('full')
        }
        await broker.publish(topic, message, options)
      },
    }),
    onError: (error) => errors.push(`${error}`),
    modules: [
      defineModule('a', {
        consumers: [
          on(Paid, { retries: 1, backoff: 1 }, (_, info) => {
            ids.push(info.id)
            throw new Error('no')
          }),
        ],
      }),
    ],
  })
  await app.start()
  const message = JSON.stringify({ id: 42, partitionkey: 7, data: { order: 'o1' } })
  await broker.publish('paid', message, { id: '42' })
  await until(() => sent.length === 2)
  await app.stop()
  assert.deepEqual(ids, ['42', '42', '42', '42'])
  assert.deepEqual(sent[1]!.options, { id: '42', key: '7' })
  assert.deepEqual(errors, [
    'Error: no',
    'Error: The dead letter of "paid" cannot be stored, so the event comes back: full',
    'Error: no',
  ])
})

test('the reason of a refused dead letter is reported, also when it is not an Error', async () => {
  const { broker } = recording()
  const Paid = event('paid', { order: t.string() })
  const errors: string[] = []
  const app = createApp({
    bus: createBus({
      ...broker,
      publish: (topic, ...rest) =>
        topic.includes('.dead.') ? Promise.reject('full') : broker.publish(topic, ...rest),
    }),
    onError: (error) => errors.push(`${error}`),
    modules: [
      defineModule('a', {
        consumers: [on(Paid, { retries: 0 }, () => Promise.reject(new Error('no')))],
      }),
    ],
  })
  await app.start()
  await broker.publish('paid', '{"id":"e1","data":{"order":"o1"}}', { id: 'e1' })
  await until(() => errors.length === 2)
  await app.stop()
  assert.match(errors[1]!, /comes back: full$/)
})

test('an event is not sent with an empty id', async () => {
  const { broker, sent } = recording()
  const Paid = event('paid', { order: t.string() })
  await assert.rejects(createBus(broker).publish(Paid, { order: 'o1' }, { id: '' }), /"paid".*"id"/)
  assert.equal(sent.length, 0)
})

test('memory and Redis still take a message without options, as before 0.2', async () => {
  const calls: string[] = []
  const redis = {
    call: async (command: string) => void calls.push(command),
    duplicate: () => redis,
    disconnect() {},
  }
  const memory = memoryBroker()
  // @ts-expect-error the options are required
  await memory.publish('paid.dead.a', 'x')
  // @ts-expect-error the options are required
  await redisBroker(redis).publish('paid', 'x')
  assert.equal(memory.dead.length, 1)
  assert.deepEqual(calls, ['XADD'])
})

test('the broker starts with every topic, after the modules and before it subscribes', async () => {
  const log: string[] = []
  const memory = memoryBroker()
  const broker: Broker = {
    ...memory,
    async start(topics) {
      log.push(`start ${topics.join(' ')}`)
    },
    subscribe(topic, ...rest) {
      log.push(`subscribe ${topic}`)
      return memory.subscribe(topic, ...rest)
    },
  }
  const One = event('one', { id: t.int() })
  const Two = event('two', { id: t.int() })
  const nothing = () => {}
  const app = createApp({
    bus: createBus(broker),
    modules: [
      defineModule('a', {
        start: () => void log.push('module'),
        consumers: [on(One, nothing), on(One, { name: 'copy' }, nothing)],
      }),
      defineModule('b', { consumers: [on(One, nothing), on(Two, nothing)] }),
    ],
  })
  await app.start()
  await app.stop()
  assert.deepEqual(log, [
    'module',
    'start one one.dead.a one.dead.a.copy one.dead.b two two.dead.b',
    'subscribe one',
    'subscribe one',
    'subscribe one',
    'subscribe two',
  ])

  log.length = 0
  const publisher = createApp({ bus: createBus(broker), modules: [defineModule('a', {})] })
  await publisher.start()
  await publisher.stop()
  assert.deepEqual(log, ['start '])
})

test('an app does not start when its broker cannot', async () => {
  let subscribed = 0
  let isStopped = false
  const memory = memoryBroker()
  const broker: Broker = {
    ...memory,
    start: async () => {
      throw new Error('topic "one" is missing')
    },
    subscribe(...args) {
      subscribed++
      return memory.subscribe(...args)
    },
  }
  const app = createApp({
    bus: createBus(broker),
    modules: [
      defineModule('a', {
        stop: () => {
          isStopped = true
        },
        consumers: [on(event('one', { id: t.int() }), () => {})],
      }),
    ],
  })
  await assert.rejects(app.start(), /topic "one" is missing/)
  assert.equal(subscribed, 0)
  assert.equal(isStopped, true)
})

test('memory and Redis refuse a transaction, because they cannot keep it', async () => {
  const Paid = event('paid', { order: t.string() })
  const calls: string[] = []
  const redis = {
    call: async (command: string) => void calls.push(command),
    duplicate: () => redis,
    disconnect() {},
  }
  for (const broker of [memoryBroker(), redisBroker(redis)]) {
    // `null` is a transaction that somebody forgot to open.
    for (const tx of [{}, null]) {
      await assert.rejects(createBus(broker).publish(Paid, { order: 'o1' }, { tx }), /"tx"/)
    }
  }
  assert.deepEqual(calls, [])
  await createBus(redisBroker(redis)).publish(Paid, { order: 'o1' }, { tx: undefined })
  assert.deepEqual(calls, ['XADD'])
})

test('memory gives a rejected message back after a wait, and others go first', async () => {
  const broker = memoryBroker()
  const seen: string[] = []
  const stop = await broker.subscribe('x', 'g', 1, async (message, deliveries) => {
    seen.push(`${message}${deliveries}`)
    if (message === 'a' && deliveries < 3) throw new Error('later')
    if (message === 'c') throw new Error('never')
  })
  await broker.publish('x', 'a', { id: '1' })
  await broker.publish('x', 'b', { id: '2' })
  await until(() => seen.length === 4)
  assert.deepEqual(seen, ['a1', 'b1', 'a2', 'a3'])

  await broker.publish('x', 'c', { id: '3' })
  await until(() => seen.length === 5)
  const start = performance.now()
  await stop()
  assert.ok(performance.now() - start < 200, 'stopping must not wait for the next try')

  // This one fails only while the broker stops.
  let fail = () => {}
  const stopLate = await broker.subscribe('y', 'g', 1, async () => {
    seen.push('y')
    await new Promise<void>((_, reject) => {
      fail = () => reject(new Error('closing'))
    })
  })
  await broker.publish('y', 'y', { id: '4' })
  await until(() => seen.length === 6)
  const stopped = stopLate()
  fail()
  await stopped
  await new Promise((resolve) => setTimeout(resolve, 800))
  assert.equal(seen.length, 6, 'nothing comes back after the stop')
})
