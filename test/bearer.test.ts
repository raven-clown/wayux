import assert from 'node:assert/strict'
import { test } from 'node:test'
import { bearer, createApp, route, serve } from '../src/index.ts'
import { http } from './support/http.ts'

const find = (token: string) => (token === 'good' ? { user: { id: 1 } } : undefined)

test('bearer lets a good token in and adds what the callback returns', async () => {
  const seen: string[] = []
  const auths = {
    sync: bearer(find),
    async: bearer(async (token) => find(token)),
    context: bearer((token, c) => {
      seen.push(`${c.method} ${c.path} ${token}`)
      return find(token)
    }),
  }
  const app = createApp({
    routes: Object.entries(auths).map(([name, auth]) =>
      route.with(auth).get(`/${name}`, (c) => c.user),
    ),
  })
  for (const name of Object.keys(auths)) {
    for (const value of ['Bearer good', 'bearer good', 'BEARER   good ']) {
      const reply = await http(app, `/${name}`, { headers: { authorization: value } })
      assert.equal(reply.status, 200, value)
      assert.deepEqual(await reply.json(), { id: 1 })
      assert.equal(reply.headers.get('www-authenticate'), null)
    }
  }
  assert.equal(seen[0], 'GET /context good')
})

test('anything else is a 401 that says how to log in', async () => {
  const asked: string[] = []
  const errors: unknown[] = []
  const auth = bearer(async (token) => {
    asked.push(token)
    return find(token)
  })
  let ran = 0
  const app = createApp({
    routes: [route.with(auth).get('/', () => ++ran)],
    onError: (error) => void errors.push(error),
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    for (const value of [
      undefined,
      '',
      'good',
      'Bearer',
      'Bearer ',
      'Bearergood',
      'Basic good',
      'Bearer good good',
      'xBearer good',
      'Bearer wrong',
    ]) {
      const init = { headers: value === undefined ? {} : { authorization: value } }
      for (const reply of [await http(app, '/', init), await fetch(server.url, init)]) {
        assert.equal(reply.status, 401, String(value))
        assert.equal(reply.headers.get('www-authenticate'), 'Bearer')
        assert.equal(((await reply.json()) as any).code, 'unauthorized')
      }
    }
  } finally {
    await server.close()
  }
  assert.deepEqual([ran, errors], [0, []])
  // The callback never has to check for an empty token itself.
  assert.deepEqual(asked, ['wrong', 'wrong'])
})

test('a callback may answer with yes or no, and one that breaks is not a 401', async () => {
  const errors: any[] = []
  const app = createApp({
    routes: [
      route.with(bearer((token) => token === 'good')).get('/check', () => 'in'),
      route
        .with(
          bearer(() => {
            throw new Error('database is down')
          }),
        )
        .get('/broken', () => 'in'),
    ],
    onError: (error) => void errors.push(error),
  })
  const call = async (path: string, token: string) =>
    (await http(app, path, { headers: { authorization: `Bearer ${token}` } })).status
  assert.deepEqual([await call('/check', 'good'), await call('/check', 'bad')], [200, 401])
  assert.equal(await call('/broken', 'good'), 500)
  assert.equal(errors[0].message, 'database is down')
})

test('an object with an empty value is not a login', async () => {
  const login = (found: unknown) => bearer(() => found as object)
  class Account {
    #id: number
    constructor(id: number) {
      this.#id = id
    }
    get id() {
      return this.#id
    }
  }
  const results = [
    { user: undefined },
    { user: null },
    { user: undefined, token: 'x' },
    { scopes: [], user: null },
    {},
    0,
    '',
    // What `ok && user` and `rows.length && rows[0]` give.
    { user: false },
    { user: 0 },
    { user: '' },
    // The rows of a query that found nobody.
    { user: [] },
    // Redis gives this for a hash that does not exist.
    { user: {} },
    { user: Object.create(null) },
    { user: { id: 0, isAdmin: false, deletedAt: null } },
    // A class may keep everything in private fields.
    { user: new Account(1) },
  ]
  const app = createApp({
    routes: [
      ...results.map((found, i) => route.with(login(found)).get(`/${i}`, () => 'in')),
      route.with(login(new Response('moved', { status: 418 }))).get('/stop', () => 'in'),
    ],
  })
  const call = async (path: string) =>
    (await http(app, path, { headers: { authorization: 'Bearer x' } })).status
  const statuses = await Promise.all(results.map((_, i) => call(`/${i}`)))
  assert.deepEqual(statuses, [...Array(13).fill(401), 200, 200])
  assert.equal(await call('/stop'), 418)
})

test('a lookup without await is a mistake, and lets nobody in', async () => {
  const errors: any[] = []
  const auth = bearer((() => ({ user: Promise.resolve(undefined) })) as () => object)
  const app = createApp({
    routes: [route.with(auth).get('/', () => 'in')],
    onError: (error) => void errors.push(error),
  })
  const reply = await http(app, '/', { headers: { authorization: 'Bearer x' } })
  assert.equal(reply.status, 500)
  assert.match(errors[0].message, /"user" is a promise.*await/)
})

test('openapi shows the 401', () => {
  const app = createApp({ routes: [route.with(bearer(find)).get('/', () => 1)] })
  assert.ok((app.openapi() as any).paths['/'].get.responses[401])
})
