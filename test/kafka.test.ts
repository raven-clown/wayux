import assert from 'node:assert/strict'
import { subscribe, unsubscribe } from 'node:diagnostics_channel'
import { type TestContext, test } from 'node:test'
import { Admin, Consumer, compatibilityPartitioner, Producer } from '@platformatic/kafka'
import { waitAtMost } from '../src/base/promise.ts'
import { type KafkaBrokerOptions, kafkaBroker } from '../src/brokers/kafka/kafka.ts'
import { readTopic } from '../src/brokers/kafka/reader.ts'
import { createApp, createBus, defineModule, event, on, t as type } from '../src/index.ts'
import { contract } from './support/contract.ts'
import { createGate } from './support/gate.ts'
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
  /** For a shorter `patience` than users get. */
  const read = (topic: string, patience: number, handle: (message: string) => Promise<void>) => {
    const client = { clientId: 'test', bootstrapBrokers: servers!.split(',') }
    const name = prefix + topic
    const reader = readTopic({ client, topic: name, group: `g:${name}`, patience }, 10, handle)
    t.after(() => reader.stop())
    return reader
  }
  return { prefix, admin, make, ends, count, committed, read }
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

test('Kafka: a process that joins or leaves makes no event run twice', { skip }, async (t) => {
  const { make, committed } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  const seen: string[] = []
  const work = async (message: string) => {
    await new Promise((r) => setTimeout(r, 5))
    seen.push(message)
  }
  const send = (n: number) => broker.publish('work', `${n}`, { id: `${n}`, key: `${n % 50}` })
  const stop = await broker.subscribe('work', 'g', 5, work)
  const sent = Promise.all(messages(2000).map(send))
  await until(() => seen.length > 100)
  const leave = await make().subscribe('work', 'g', 5, work)
  const before = seen.length
  await until(() => seen.length > before + 300, 10_000)
  await leave()
  await sent
  await until(async () => (await committed('g', 'work')) === 2000n, 10_000)
  assert.equal(new Set(seen).size, 2000)
  assert.equal(seen.length, 2000, 'some events ran twice')
  await stop()
})

test('Kafka: a slow handler does not hold up another process for long', { skip }, async (t) => {
  const { make, committed, read } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  const slow = createGate()
  const first: string[] = []
  // One event in each partition, and none of them ends.
  const keys = messages(6).map((n) => messages(100).find((k) => partitionOf(`${k}`) === n))
  for (const key of keys) await broker.publish('work', `${key}`, { id: `${key}`, key: `${key}` })
  const one = read('work', 300, async (message) => {
    first.push(message)
    await slow.opened
  })
  await one.joined
  await until(() => first.length === 6)
  const second: string[] = []
  const two = read('work', 300, async (message) => {
    second.push(message)
  })
  await two.joined
  await until(() => second.length === 3, 8_000)
  await until(async () => (await committed('g', 'work')) === 3n)
  slow.open()
  // The first process finishes the three that it kept. The other three are not its own any more.
  await until(async () => (await committed('g', 'work')) === 6n)
  await Promise.all([one.stop(), two.stop()])
})

test('Kafka: a handler that never ends does not hold up the stop', { skip }, async (t) => {
  const { make, committed, read } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  for (const n of [1, 2, 3]) await broker.publish('work', `${n}`, { id: `${n}`, key: 'k' })
  let runs = 0
  const reader = read('work', 300, async (message) => {
    runs++
    if (message === '2') await new Promise(() => {})
  })
  await until(() => runs === 2)
  const start = Date.now()
  await reader.stop()
  assert.ok(Date.now() - start < 2_000, `the stop took ${Date.now() - start} ms`)
  assert.equal(await committed('g', 'work'), 1n)
  const second: string[] = []
  const again = await broker.subscribe('work', 'g', 10, async (message) => {
    second.push(message)
  })
  await until(() => second.length === 2)
  assert.deepEqual(second, ['2', '3'])
  await again()
})

test('Kafka: a stop does not wait for the events that have not started', { skip }, async (t) => {
  const { make, prefix, admin, committed } = setUp(t)
  await admin.createTopics({ topics: [`${prefix}work`], partitions: 1, replicas: 1 })
  const broker = make()
  await Promise.all(messages(1000).map((n) => broker.publish('work', `${n}`, { id: `${n}` })))
  let isStopping = false
  let done = 0
  const stop = await broker.subscribe('work', 'g', 10, async () => {
    if (isStopping) assert.fail('started after the stop')
    await new Promise((r) => setTimeout(r, 100))
    done++
  })
  await until(() => done >= 10)
  isStopping = true
  const start = Date.now()
  await stop()
  assert.ok(Date.now() - start < 1_500, `the stop took ${Date.now() - start} ms`)
  assert.equal(await committed('g', 'work'), BigInt(done))
})

test('Kafka: a process that lost its place in the group goes on, and repeats nothing', {
  skip,
}, async (t) => {
  const { make, prefix, admin, committed } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  const seen: string[] = []
  const stop = await broker.subscribe('work', 'g', 10, async (message) => {
    await new Promise((r) => setTimeout(r, 5))
    seen.push(message)
  })
  const send = (n: number) => broker.publish('work', `${n}`, { id: `${n}`, key: `${n % 50}` })
  let sent = 0
  const sendFor = async (ms: number) => {
    for (const end = Date.now() + ms; Date.now() < end; await new Promise((r) => setTimeout(r, 50)))
      await Promise.all(messages(20).map(() => send(sent++)))
  }
  await sendFor(500)
  const groupId = `g:${prefix}work`
  const [group] = (await admin.describeGroups({ groups: [groupId] })).values()
  const members = [...group!.members.keys()].map((memberId) => ({ memberId }))
  await admin.removeMembersFromConsumerGroup({ groupId, members })
  await sendFor(3_000)
  await until(() => new Set(seen).size === sent, 4_000)
  await until(async () => (await committed('g', 'work')) === BigInt(sent))
  assert.equal(seen.length, sent, 'some events ran twice')
  await stop()
})

test('Kafka: late work never moves the commit of another process back', { skip }, async (t) => {
  const { prefix, admin, make, read, committed } = setUp(t)
  await admin.createTopics({ topics: [`${prefix}work`], partitions: 1, replicas: 1 })
  const created: Consumer[] = []
  const onCreated = (message: unknown) => {
    const { instance } = message as { instance: unknown }
    if (instance instanceof Consumer) created.push(instance)
  }
  subscribe('plt:kafka:instances', onCreated)
  t.after(() => unsubscribe('plt:kafka:instances', onCreated))
  const broker = make()
  const sendTen = (from: number) =>
    Promise.all(messages(10).map((n) => broker.publish('work', `${from + n}`, { id: `${n}` })))
  await sendTen(0)
  const slow = createGate()
  const first = read('work', 15_000, () => slow.opened)
  await first.joined
  const [{ memberId }] = created as [Consumer]
  const seen = new Set<string>()
  const second = read('work', 15_000, async (message) => {
    seen.add(message)
  })
  await second.joined
  const members = [{ memberId: memberId! }]
  await admin.removeMembersFromConsumerGroup({ groupId: `g:${prefix}work`, members })
  await until(() => seen.size === 10, 10_000)
  await sendTen(10)
  await until(async () => (await committed('g', 'work')) === 20n, 10_000)
  // The client does this for each request that Kafka refuses, also while it already joins.
  await waitAtMost(3_000, created[0]!.joinGroup({}))
  slow.open()
  await new Promise((r) => setTimeout(r, 1_000))
  assert.equal(await committed('g', 'work'), 20n)
})

test('Kafka: goes on with its work while another process holds up the group', {
  skip,
}, async (t) => {
  const { make, prefix } = setUp(t)
  const broker = make()
  await broker.start!(['work'])
  const seen = new Set<string>()
  const stop = await broker.subscribe('work', 'g', 10, async (message) => {
    seen.add(message)
  })
  let hasJoined = false
  let isSilent = false
  // It joins once and then goes silent, as a process does that was killed.
  const silent = new Consumer({
    clientId: 'test',
    bootstrapBrokers: servers!.split(','),
    groupId: `g:${prefix}work`,
    sessionTimeout: 6_000,
    protocols: [{ name: 'cooperative-sticky', version: 3 }],
    protocolsMetadata: () => {
      if (!hasJoined) return Buffer.alloc(0)
      isSilent = true
      return new Promise(() => {})
    },
  })
  t.after(() => silent.close(true).catch(() => {}))
  silent.on('consumer:group:join', () => {
    hasJoined = true
  })
  silent.topics.track(`${prefix}work`)
  silent.joinGroup({}).catch(() => {})
  await until(() => isSilent, 10_000)
  const send = (n: number) => broker.publish('work', `${n}`, { id: `${n}`, key: `${n}` })
  await Promise.all(messages(100).map(send))
  // Three of the six partitions wait six seconds, until Kafka gives up on the silent process.
  await until(() => seen.size > 25, 2_000)
  assert.ok(seen.size < 100, 'the other process was not in the group')
  await until(() => seen.size === 100, 15_000)
  await stop()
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
