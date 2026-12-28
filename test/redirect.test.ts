import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createClient } from '../src/client/client.ts'
import { createApp, middleware, redirect, route, serve, t } from '../src/index.ts'
import { http, quiet } from './support/http.ts'

test('a redirect sends the path as given, with 302 or the status you name', async () => {
  const app = createApp({
    routes: [
      route.get('/relative', () => redirect('/new?a=1#top')),
      route.get('/absolute', () => redirect('https://example.com/x', 301)),
      ...([301, 302, 303, 307, 308] as const).map((status) =>
        route.post(`/as/${status}`, { status: 201 }, () => redirect('../new', status)),
      ),
    ],
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  const overNetwork = (path: string, method: string) =>
    fetch(server.url + path, { method, redirect: 'manual' })
  const inside = (path: string, method: string) => http(app, path, { method })
  try {
    for (const call of [inside, overNetwork]) {
      const read = async (path: string, method = 'GET') => {
        const { status, headers, body } = await call(path, method)
        await body?.cancel()
        return [status, headers.get('location')]
      }
      assert.deepEqual(await read('/relative'), [302, '/new?a=1#top'])
      assert.deepEqual(await read('/absolute'), [301, 'https://example.com/x'])
      for (const status of [301, 302, 303, 307, 308]) {
        assert.deepEqual(await read(`/as/${status}`, 'POST'), [status, '../new'])
      }
    }
  } finally {
    await server.close()
  }
})

test('what a header cannot carry is encoded, and what is encoded stays', async () => {
  const query = { to: t.string() }
  const app = createApp({ routes: [route.get('/', { query }, (c) => redirect(c.query.to))] })
  for (const [to, location] of [
    ['/\u0e2a\u0e27 \u{1f600}', '/%E0%B8%AA%E0%B8%A7%20%F0%9F%98%80'],
    ['/a%20b?q=100%25', '/a%20b?q=100%25'],
    ['/a\r\nset-cookie: x=1', '/a%0D%0Aset-cookie:%20x=1'],
  ] as const) {
    const response = await http(app, `/?to=${encodeURIComponent(to)}`)
    assert.equal(response.status, 302)
    assert.equal(response.headers.get('location'), location)
    assert.equal(response.headers.get('set-cookie'), null)
  }
})

test('another status is a mistake in the code', async () => {
  const errors: any[] = []
  const app = createApp({
    routes: [route.get('/', () => redirect('/x', 200 as 302))],
    onError: (error) => void errors.push(error),
  })
  assert.equal((await http(app, '/')).status, 500)
  assert.match(errors[0].message, /redirect: the status must be 301, 302, 303, 307 or 308/)
})

test('a middleware can redirect, and headers set before stay', async () => {
  const login = middleware((c) => {
    c.set('x-seen', '1')
    return c.header('x-user') ? { user: 'a' } : redirect('/login', 303)
  })
  const app = createApp({ ...quiet, routes: [route.with(login).get('/me', (c) => c.user)] })
  const away = await http(app, '/me')
  assert.deepEqual([away.status, away.headers.get('location')], [303, '/login'])
  assert.equal(away.headers.get('x-seen'), '1')
  assert.equal(await (await http(app, '/me', { headers: { 'x-user': '1' } })).text(), 'a')
})

test('a redirect that nothing followed never looks like a success to the client', async () => {
  let charged = 0
  const login = middleware(() => redirect('/login'))
  const app = createApp({
    routes: [
      route.get('/old', () => redirect('/new', 301)),
      route.get('/new', () => 'new'),
      route.with(login).post('/charge', () => ++charged),
    ],
  })
  const old = await createClient(app)['GET /old']()
  assert.deepEqual([old.status, old.error?.code], [301, 'bad_response'])
  assert.equal(old.headers.get('location'), '/new')
  const charge = await createClient(app)['POST /charge']()
  assert.deepEqual([charge.status, charge.error?.code, charged], [302, 'bad_response', 0])

  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    const followed = await createClient<typeof app>(server.url)['GET /old']()
    assert.deepEqual([followed.status, followed.data], [200, 'new'])
  } finally {
    await server.close()
  }
})
