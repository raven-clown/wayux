import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  connect,
  createApp,
  createBus,
  defineModule,
  memoryBroker,
  on,
  route,
  select,
  serve,
  t,
} from '../src/index.ts'
import { Placed } from './support/contract.ts'

test('modules: select, connect in process or over the network, trace passed on', async () => {
  const seen: (string | null)[] = []
  const users = defineModule('users', {
    routes: [
      route.get('/users/:id', { returns: { id: t.string() }, errors: { not_found: 404 } }, (c) => {
        seen.push(c.header('traceparent'))
        if (c.params.id === '0') throw c.fail('not_found')
        return { id: c.params.id }
      }),
    ],
  })
  const other = defineModule('other', { routes: [route.get('/o', () => 1)] })
  const trace = `00-${'a'.repeat(32)}-${'b'.repeat(16)}-01`
  const server = await serve(createApp({ modules: [users] }), {
    port: 0,
    hostname: '127.0.0.1',
    signals: false,
  })
  for (const api of [connect(users), connect(users, server.url)]) {
    assert.deepEqual(
      (await api['GET /users/:id']({ params: { id: '5' }, from: { traceparent: trace } })).data,
      { id: '5' },
    )
    assert.equal((await api['GET /users/:id']({ params: { id: '0' } })).error?.code, 'not_found')
  }
  await server.close()
  assert.ok([seen[0], seen[2]].every((s) => s!.startsWith(`00-${'a'.repeat(32)}`) && s !== trace))
  const picked = createApp({ modules: select([users, other], 'other') })
  assert.equal(picked.routes.length, 1)
  assert.throws(() => select([users], 'nope'), /no module "nope"/)
  assert.throws(
    () => createApp({ modules: [defineModule('a', { consumers: [on(Placed, () => {})] })] }),
    /needs a "bus"/,
  )
})

test('a module named "bus" counts for readiness next to the real bus', async () => {
  let isReady = false
  const app = createApp({
    bus: createBus(memoryBroker()),
    modules: [defineModule('bus', { ready: () => isReady })],
  })
  assert.deepEqual(await app.ready(), { ok: false, checks: { bus: false } })
  isReady = true
  assert.deepEqual(await app.ready(), { ok: true, checks: { bus: true } })
})

test('a check that hangs is not ready, and the others keep their result', async () => {
  let calls = 0
  let finish = (_: unknown) => {}
  const app = createApp({
    modules: [
      defineModule('db', {
        readyTimeout: 100,
        ready: () => {
          calls++
          return new Promise((resolve) => {
            finish = resolve
          })
        },
      }),
      defineModule('cache', { ready: () => true }),
      defineModule('mail', { ready: () => false }),
    ],
  })
  const hanging = { ok: false, checks: { db: false, cache: true, mail: false } }
  assert.deepEqual(await app.ready(), hanging)
  assert.deepEqual(await app.ready(), hanging)
  assert.equal(calls, 1, 'a check that still runs is not started again')

  const late = app.ready()
  finish(true)
  assert.equal((await late).checks.db, false, 'its time was over before this probe')
  await new Promise((resolve) => setImmediate(resolve))
  const again = app.ready()
  assert.equal(calls, 2, 'a check that ended is started again')
  finish(true)
  assert.equal((await again).checks.db, true)
})

test('a check that never ends is started again after 10 times its limit', async () => {
  const ends: ((isReady: boolean) => void)[] = []
  const ready = () => new Promise<boolean>((resolve) => ends.push(resolve))
  const app = createApp({ modules: [defineModule('db', { readyTimeout: 50, ready })] })
  assert.equal((await app.ready()).ok, false)
  await new Promise((resolve) => setTimeout(resolve, 500))
  const next = app.ready()
  assert.equal(ends.length, 2)

  ends[0]!(false)
  await new Promise((resolve) => setImmediate(resolve))
  const same = app.ready()
  assert.equal(ends.length, 2, 'the late end of the first check changes nothing')
  ends[1]!(true)
  assert.deepEqual([(await next).ok, (await same).ok], [true, true])
})

test('a check that is always too slow does not go in and out of ready', async () => {
  const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
  const db = defineModule('db', { readyTimeout: 40, ready: () => wait(60) })
  const app = createApp({ modules: [db] })
  const probes: Promise<{ ok: boolean }>[] = []
  for (let i = 0; i < 6; i++) {
    probes.push(app.ready())
    await wait(40)
  }
  assert.deepEqual(
    (await Promise.all(probes)).map(({ ok }) => ok),
    Array(6).fill(false),
  )
})

test('a broker that hangs is not ready after 2 seconds', async () => {
  const broker = { ...memoryBroker(), ready: () => new Promise<boolean>(() => {}) }
  const app = createApp({ bus: createBus(broker) })
  assert.deepEqual(await app.ready(), { ok: false, checks: { bus: false } })
})

test('a check that fails after the limit is quiet, and no timer stays behind', async () => {
  const unhandled: unknown[] = []
  const note = (error: unknown) => unhandled.push(error)
  process.on('unhandledRejection', note)
  try {
    let fail = (_: Error) => {}
    const late = defineModule('late', {
      readyTimeout: 20,
      ready: () =>
        new Promise((_, reject) => {
          fail = reject
        }),
    })
    const app = createApp({ modules: [late] })
    assert.equal((await app.ready()).ok, false)
    fail(new Error('too late'))
    await new Promise((resolve) => setImmediate(resolve))
    assert.deepEqual(unhandled, [])

    const timers = () => process.getActiveResourcesInfo().filter((x) => x === 'Timeout').length
    const before = timers()
    const quick = createApp({ modules: [defineModule('quick', { ready: () => true })] })
    assert.equal((await quick.ready()).ok, true)
    assert.equal(timers(), before)
  } finally {
    process.off('unhandledRejection', note)
  }
})

test('readyTimeout has to be a time that a timer can wait', () => {
  for (const readyTimeout of [0, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
    const db = defineModule('db', { ready: () => true, readyTimeout })
    assert.throws(() => createApp({ modules: [db] }), /Module "db": .* from 1 to 2147483647/)
  }
})
