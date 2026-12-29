import assert from 'node:assert/strict'
import { subscribe, unsubscribe } from 'node:diagnostics_channel'
import { type TestContext, test } from 'node:test'
import { Admin, compatibilityPartitioner, Producer } from '@platformatic/kafka'
import { type KafkaBrokerOptions, kafkaBroker } from '../src/brokers/kafka/kafka.ts'
import { createApp, createBus, defineModule, event, on, t as type } from '../src/index.ts'
import { contract } from './support/contract.ts'
import { until } from './support/until.ts'

const servers = process.env.KAFKA_SERVERS
const skip = !servers
const Numbered = event('numbered', { key: type.string(), n: type.int() }, { key: 'key' })
const Plain = event('plain', { n: type.int() })

/** Every test has topics of its own, so nothing has to be emptied first. */
function setUp(t: TestContext, options: KafkaBrokerOptions = {}) {
  const prefix = `test-${crypto.randomUUID()}.`
  const admin = new Admin({ clientId: 'test', bootstrapBrokers: servers!.split(',') })
  t.after(async () => {
    const mine = (await admin.listTopics()).filter((name) => name.startsWith(prefix))
    if (mine.length) await admin.deleteTopics({ topics: mine })
    await admin.close()
  })
  const make = (more: KafkaBrokerOptions = {}) => {
    const broker = kafkaBroker(servers!, { prefix, createTopics: true, ...options, ...more })
    t.after(() => broker.close())
    return broker
  }
  /** The end of each partition, which counts the messages in it. */
  const ends = async (topic: string) => {
    const partitions = Array.from({ length: 6 }, (_, partitionIndex) => ({
      partitionIndex,
      timestamp: -1n,
    }))
    const found = await admin.listOffsets({ topics: [{ name: prefix + topic, partitions }] })
    // Kafka may answer in another order than we asked.
    const sorted = found[0]!.partitions.sort((a, b) => a.partitionIndex - b.partitionIndex)
    return sorted.map(({ offset }) => offset)
  }
  const count = async (topic: string) =>
    Number((await ends(topic)).reduce((sum, end) => sum + end, 0n))
  const committed = async (group: string, topic: string) => {
    const groups = [`${group}:${prefix}${topic}`]
    const [found] = await admin.listConsumerGroupOffsets({ groups })
    const partitions = found?.topics.flatMap((each) => each.partitions) ?? []
    return partitions.reduce((sum, { committedOffset: end }) => sum + (end > 0n ? end : 0n), 0n)
  }
  return { prefix, admin, make, ends, count, committed }
}

const messages = (count: number) => Array.from({ length: count }, (_, n) => n)
/** Where the Java client puts this key, in a topic with 6 partitions. */
const partitionOf = (key: string) => compatibilityPartitioner({ topic: '' }, Buffer.from(key)) % 6

test('events on Kafka: same behaviour', { skip }, async (t) => {
  const { make, count, committed } = setUp(t)
  await contract(make, (group) => count(`placed.dead.${group}`))
  assert.equal(await committed('b', 'placed'), 3n)
})

test('Kafka: events with one key stay in order, others are spread', { skip }, async (t) => {
  const { make, ends } = setUp(t)
  const bus = createBus(make())
  const seen: number[] = []
  const app = createApp({
    bus,
    modules: [
      defineModule('m', {
        consumers: [
          on(Numbered, async ({ n }) => {
            await new Promise((r) => setTimeout(r, n % 3))
            seen.push(n)
          }),
          on(Plain, () => {}),
        ],
      }),
    ],
  })
  await app.start()
  t.after(() => app.stop())
  await Promise.all(messages(100).map((n) => bus.publish(Numbered, { key: 'k', n })))
  await until(() => seen.length === 100)
  assert.deepEqual(seen, messages(100))
  assert.deepEqual(
    await ends('numbered'),
    messages(6).map((n) => (n === partitionOf('k') ? 100n : 0n)),
  )
  await Promise.all(messages(100).map((n) => bus.publish(Plain, { n })))
  const used = (await ends('plain')).filter((end) => end > 0n)
  assert.ok(used.length > 3, `100 events without a key went to ${used.length} of 6 partitions`)
})

test('Kafka: the commit never passes a slow event, and reading stops at 1,000', {
  skip,
}, async (t) => {
  const { make, committed, prefix, admin } = setUp(t)
  await admin.createTopics({ topics: [`${prefix}work`], partitions: 1, replicas: 1 })
  const broker = make()
  await Promise.all(messages(1500).map((n) => broker.publish('work', `${n}`, { id: `${n}` })))
  const slow = createGate()
  const seen = new Set<string>()
  const stop = await broker.subscribe('work', 'g', 10, async (message) => {
    seen.add(message)
    if (message === '3') await slow.opened
  })
  // Three are done and committed. After them 1,000 are not, because event 3 still runs.
  await until(() => seen.size === 1003)
  await until(async () => (await committed('g', 'work')) === 3n)
  await new Promise((r) => setTimeout(r, 700))
  assert.equal(seen.size, 1003)
  assert.equal(await committed('g', 'work'), 3n)
  slow.open()
  await until(() => seen.size === 1500)
  await until(async () => (await committed('g', 'work')) === 1500n)
  await stop()
})

test('Kafka: one slow key holds up neither other keys nor other partitions', {
  skip,
}, async (t) => {
  const { make, committed } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  const slow = createGate()
  const all = messages(6000)
  // 60 keys, so every partition gets some.
  const sent = all.map((n) => broker.publish('work', `${n}`, { id: `${n}`, key: `k${n % 60}` }))
  await Promise.all(sent)
  const seen = new Set<string>()
  const stop = await broker.subscribe('work', 'g', 10, async (message) => {
    if (message === '0') await slow.opened
    seen.add(message)
  })
  const sameAsSlow = all.filter((n) => partitionOf(`k${n % 60}`) === partitionOf('k0'))
  // All of the other partitions, and of the slow one the first 1,000 without the slow key.
  const reachable = sameAsSlow.slice(0, 1000).filter((n) => n % 60 !== 0)
  await until(() => seen.size === all.length - sameAsSlow.length + reachable.length, 10_000)
  await new Promise((r) => setTimeout(r, 300))
  assert.equal(seen.size, all.length - sameAsSlow.length + reachable.length)
  slow.open()
  await until(() => seen.size === all.length, 10_000)
  await until(async () => (await committed('g', 'work')) === 6000n)
  await stop()
})

test('Kafka: an event that fails comes back, and its commit waits', { skip }, async (t) => {
  const { make, committed } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  for (const n of [1, 2, 3]) await broker.publish('work', `${n}`, { id: `${n}`, key: 'k' })
  const seen: string[] = []
  const stop = await broker.subscribe('work', 'g', 10, async (message, deliveries) => {
    seen.push(`${message}#${deliveries}`)
    if (message === '2' && deliveries < 2) throw new Error('again')
  })
  await until(() => seen.length === 2)
  await until(async () => (await committed('g', 'work')) === 1n)
  await until(() => seen.length === 4)
  assert.deepEqual(seen, ['1#1', '2#1', '2#2', '3#1'])
  await until(async () => (await committed('g', 'work')) === 3n)
  await stop()
})

test('Kafka: stopping keeps an unfinished event for the next start', { skip }, async (t) => {
  const { make, committed } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  for (const n of [1, 2, 3]) await broker.publish('work', `${n}`, { id: `${n}`, key: 'k' })
  const first: string[] = []
  const stop = await broker.subscribe('work', 'g', 10, async (message) => {
    first.push(message)
    if (message === '2') throw new Error('not now')
  })
  await until(() => first.length === 2)
  await stop()
  assert.equal(await committed('g', 'work'), 1n)
  const second: string[] = []
  const again = await make().subscribe('work', 'g', 10, async (message) => {
    second.push(message)
  })
  await until(() => second.length === 2)
  assert.deepEqual(second, ['2', '3'])
  await again()
})

test('Kafka: names every missing topic and how to create it', { skip }, async (t) => {
  const { make, prefix, admin } = setUp(t, { createTopics: false })
  const broker = make()
  const problem = await broker.start!(['paid', 'paid.dead.mail']).catch((e: Error) => e.message)
  assert.ok(problem, 'the start has to fail')
  for (const name of ['paid', 'paid.dead.mail']) {
    const command = `kafka-topics.sh --bootstrap-server ${servers} --create --topic ${prefix}${name}`
    assert.ok(problem.includes(command), problem)
  }
  // An event that nobody in this app reads is checked when it is sent for the first time.
  const send = () => broker.publish('paid', 'x', { id: '1' })
  await assert.rejects(send(), /kafka-topics\.sh .*paid/)
  await admin.createTopics({ topics: [`${prefix}paid`], partitions: 1, replicas: 1 })
  // Kafka lists a new topic only after a moment.
  await until(() =>
    send().then(
      () => true,
      () => false,
    ),
  )
})

test('Kafka: two processes can create the same topics', { skip }, async (t) => {
  const { make } = setUp(t)
  await Promise.all([1, 2, 3].map(() => make().start!(['one', 'two'])))
})

test('Kafka: events sent at once share requests, and only the one that is too large fails', {
  skip,
}, async (t) => {
  const { make, count, prefix, admin } = setUp(t)
  const broker = make()
  // So small that the large event shares a request with the others.
  const configs = [{ name: 'max.message.bytes', value: '10000' }]
  await admin.createTopics({ topics: [`${prefix}work`], partitions: 6, replicas: 1, configs })
  await broker.start!(['work'])
  const requests = countRequests(t)
  const send = (n: number, text = 'x') => broker.publish('work', text, { id: `${n}`, key: `${n}` })
  await Promise.all(messages(100).map((n) => send(n)))
  assert.ok(requests() < 10, `100 events took ${requests()} requests`)
  const large = 'x'.repeat(20_000)
  const results = await Promise.allSettled(messages(9).map((n) => send(n, n === 4 ? large : 'x')))
  assert.deepEqual(
    results.map(({ status }) => status === 'fulfilled'),
    messages(9).map((n) => n !== 4),
  )
  // Partitions without the large event took theirs in the first request, so those are there twice.
  assert.ok((await count('work')) >= 108)
})

test('Kafka: many events fill several requests, in order', { skip }, async (t) => {
  const { make } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  const text = 'x'.repeat(1000)
  const send = (n: number) => broker.publish('work', `${n} ${text}`, { id: `${n}`, key: 'k' })
  await Promise.all(messages(5000).map(send))
  const seen: number[] = []
  const stop = await broker.subscribe('work', 'g', 10, async (message) => {
    seen.push(Number.parseInt(message, 10))
  })
  await until(() => seen.length >= 5000, 10_000)
  assert.deepEqual(seen, messages(5000))
  await stop()
})

test('Kafka: close sends what is waiting, and is safe to call twice', { skip }, async (t) => {
  const { make, count } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  const sent = messages(50).map((n) => broker.publish('work', 'x', { id: `${n}` }))
  await Promise.resolve()
  await broker.close()
  await Promise.all(sent)
  await broker.close()
  assert.equal(await count('work'), 50)
  assert.equal(await broker.ready().catch(() => false), false)
  await assert.rejects(broker.publish('work', 'x', { id: 'late' }))
})

test('Kafka: an event that is not one of ours does not stop the others', { skip }, async (t) => {
  const { make, prefix } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  const producer = new Producer({ clientId: 'test', bootstrapBrokers: servers!.split(',') })
  t.after(() => producer.close())
  // A message without a value, as compacted topics have them.
  await producer.send({ messages: [{ topic: `${prefix}work`, partition: 0, key: Buffer.of(1) }] })
  await producer.send({
    messages: [{ topic: `${prefix}work`, partition: 0, value: Buffer.from('ok') }],
  })
  const seen: string[] = []
  const stop = await broker.subscribe('work', 'g', 10, async (message) => {
    seen.push(message)
  })
  await until(() => seen.length === 2)
  assert.deepEqual(seen.sort(), ['', 'ok'])
  await stop()
})

test('Kafka: a transaction of another program does not hold up the commit', { skip }, async (t) => {
  const { make, prefix, committed, admin } = setUp(t)
  const topic = `${prefix}work`
  await admin.createTopics({ topics: [topic], partitions: 1, replicas: 1 })
  const producer = new Producer({
    clientId: 'test',
    bootstrapBrokers: servers!.split(','),
    transactionalId: prefix,
    idempotent: true,
  })
  t.after(() => producer.close())
  for (const text of ['cancelled', 'ok']) {
    const transaction = await producer.beginTransaction()
    await transaction.send({ messages: [{ topic, value: Buffer.from(text) }] })
    await (text === 'ok' ? transaction.commit() : transaction.abort())
  }
  const seen: string[] = []
  const stop = await make().subscribe('work', 'g', 10, async (message) => {
    seen.push(message)
  })
  // Two messages, and after each of them what Kafka writes for the transaction.
  await until(async () => (await committed('g', 'work')) === 4n)
  assert.deepEqual(seen, ['ok'])
  await stop()
})

test('Kafka: a second process takes part of the work, and no event is lost', {
  skip,
}, async (t) => {
  const { make, committed } = setUp(t)
  const seen: string[] = []
  const work = (who: string) => async (message: string) => {
    await new Promise((r) => setTimeout(r, 2))
    seen.push(`${who} ${message}`)
  }
  const first = make()
  await first.start!(['work'])
  const send = (n: number) => first.publish('work', `${n}`, { id: `${n}`, key: `${n}` })
  const stops = [await first.subscribe('work', 'g', 10, work('a'))]
  await Promise.all(messages(500).map(send))
  stops.push(await make().subscribe('work', 'g', 10, work('b')))
  await until(async () => (await committed('g', 'work')) === 500n, 10_000)
  await Promise.all(messages(500).map((n) => send(500 + n)))
  await until(async () => (await committed('g', 'work')) === 1000n, 10_000)
  await Promise.all(stops.map((stop) => stop()))
  const events = new Set(seen.map((each) => each.slice(2)))
  assert.equal(events.size, 1000)
  assert.ok(seen.some((each) => each.startsWith('b')))
  assert.ok(seen.some((each) => each.startsWith('a') && Number(each.slice(2)) >= 500))
})

test('Kafka: goes on when Kafka deleted what comes next', { skip }, async (t) => {
  const { make, prefix, admin } = setUp(t)
  const topic = `${prefix}work`
  await admin.createTopics({ topics: [topic], partitions: 1, replicas: 1 })
  const broker = make()
  const slow = createGate()
  const seen = new Set<string>()
  await Promise.all(messages(1500).map((n) => broker.publish('work', `${n}`, { id: `${n}` })))
  const stop = await broker.subscribe('work', 'g', 10, async (message) => {
    seen.add(message)
    if (message === '0') await slow.opened
  })
  await until(() => seen.size === 1000)
  // The next read would start at 1,500.
  await Promise.all(messages(100).map((n) => broker.publish('work', 'gone', { id: `${n}` })))
  const partitions = [{ partition: 0, offset: 1600n }]
  await admin.deleteRecords({ topics: [{ name: topic, partitions }] })
  await broker.publish('work', 'after', { id: 'after' })
  slow.open()
  await until(() => seen.has('after'))
  assert.equal(seen.has('gone'), false)
  await stop()
})

test('Kafka: close during subscribe leaves no reader behind', { skip }, async (t) => {
  const { make } = setUp(t)
  const other = make()
  await other.start!(['work'])
  const seen: string[] = []
  for (const wait of [0, 5, 15, 30]) {
    const broker = make()
    const joining = broker
      .subscribe('work', `g${wait}`, 10, async (message) => {
        seen.push(message)
      })
      .then(
        () => 'ready',
        ({ message }) => message,
      )
    await new Promise((r) => setTimeout(r, wait))
    await broker.close()
    // On a fast computer it may already have joined.
    assert.match(await joining, /^ready$|This Kafka broker is closed, so it cannot subscribe/)
    await assert.rejects(
      broker.subscribe('work', 'g', 10, async () => {}),
      /This Kafka broker is closed, so it cannot subscribe/,
    )
  }
  await other.publish('work', 'late', { id: 'late' })
  await new Promise((r) => setTimeout(r, 500))
  assert.deepEqual(seen, [])
})

test('Kafka: a topic that is gone does not hold up the others', { skip }, async (t) => {
  const { make, prefix, admin } = setUp(t)
  const broker = make()
  await broker.start!(['gone', 'work'])
  await broker.publish('gone', 'x', { id: '0' })
  await admin.deleteTopics({ topics: [`${prefix}gone`] })
  let isWaiting = false
  let lost: Promise<string> | undefined
  // Kafka still takes an event for a moment after the topic is gone.
  while (!isWaiting) {
    isWaiting = true
    lost = broker
      .publish('gone', 'x', { id: '1' })
      .then(
        () => 'sent',
        () => 'failed',
      )
      .finally(() => {
        isWaiting = false
      })
    await new Promise((r) => setTimeout(r, 200))
  }
  await broker.publish('work', 'x', { id: '2' })
  assert.ok(isWaiting)
  assert.equal(await lost, 'failed')
})

test('Kafka: says what is wrong when it cannot start', async () => {
  const broker = kafkaBroker('127.0.0.1:1')
  await assert.rejects(
    broker.publish('work', 'x', { id: '1', tx: {} }),
    /kafkaBroker sends at once, so it cannot use "tx"/,
  )
  await assert.rejects(broker.start!(['work']), /Kafka cannot list its topics: .*127\.0\.0\.1:1/)
  await broker.close()
  for (const wrong of [' ', 'a:1,', undefined as any]) {
    assert.throws(() => kafkaBroker(wrong), /needs a server, such as "localhost:9092"/)
  }
})

/** Counts what the producers of this process send, through the channel they report to. */
function countRequests(t: TestContext) {
  let count = 0
  const add = () => {
    count++
  }
  const channel = 'tracing:plt:kafka:producer:sends:start'
  subscribe(channel, add)
  t.after(() => unsubscribe(channel, add))
  return () => count
}

function createGate() {
  let open = () => {}
  const opened = new Promise<void>((resolve) => {
    open = resolve
  })
  return { opened, open }
}
