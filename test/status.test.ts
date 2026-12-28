import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createClient } from '../src/client/client.ts'
import { createApp, group, middleware, route, serve, t } from '../src/index.ts'
import { http, json, quiet } from './support/http.ts'

const User = t.object({ id: t.int() })

test('a route sends its own status, and the handler can still change it', async () => {
  const seen: number[] = []
  const look = middleware((c) => void seen.push(c.status))
  const app = createApp({
    routes: [
      group('/v1', [
        route.with(look).post('/users', { status: 201, body: User, returns: User }, (c) => c.body),
      ]),
      route.post('/jobs', { status: 202, query: { now: t.optional(t.string()) } }, (c) => {
        if (c.query.now) c.status = 200
        return 'ok'
      }),
      route.post('/fail', { status: 201, errors: { taken: 409 } }, (c) => {
        throw c.fail('taken')
      }),
      route.post('/raw', { status: 201 }, () => new Response('x', { status: 203 })),
      route.get('/events', { status: 201 }, async function* () {
        yield 1
      }),
    ],
  })
  const post = async (path: string) => (await http(app, path, json({ id: 1 }))).status
  assert.equal(await post('/v1/users'), 201)
  assert.deepEqual(seen, [201])
  assert.equal(await post('/jobs'), 202)
  assert.equal(await post('/jobs?now=1'), 200)
  assert.equal(await post('/fail'), 409)
  assert.equal(await post('/raw'), 203)
  assert.equal((await http(app, '/events')).status, 201)
})

test('an empty reply is a 204 only when the route has no status', async () => {
  const app = createApp({
    routes: [
      route.get('/none', () => {}),
      route.get('/ok', { status: 200 }, () => {}),
      route.get('/accepted', { status: 202 }, () => {}),
      route.get('/text', () => ''),
    ],
  })
  const api = createClient(app)
  const results = [
    await api['GET /none'](),
    await api['GET /ok'](),
    await api['GET /accepted'](),
    await api['GET /text'](),
  ]
  assert.deepEqual(
    results.map(({ status, data, error }) => [status, data, error]),
    [
      [204, undefined, null],
      [200, undefined, null],
      [202, undefined, null],
      [200, '', null],
    ],
  )
})

test('a status without a body drops what the handler returns', async () => {
  const app = createApp({
    ...quiet,
    routes: [
      route.delete('/a', { status: 204 }, () => true),
      route.delete('/b', { status: 205 }, () => 'gone'),
      route.delete('/stream', { status: 204 }, async function* () {
        yield 1
      }),
      // This type promises a value, so the client must see that it did not come.
      ...[204, 205].map((status) =>
        route.delete(`/late/${status}`, (c) => {
          c.status = status
          return { ok: true }
        }),
      ),
    ],
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    for (const api of [createClient(app), createClient<typeof app>(server.url)]) {
      const a = await api['DELETE /a']()
      const b = await api['DELETE /b']()
      assert.deepEqual([a.status, a.data, a.error], [204, undefined, null])
      assert.deepEqual([b.status, b.data, b.error], [205, undefined, null])
      assert.equal(a.headers.get('content-type'), null)
      const stream = await api['DELETE /stream']()
      assert.deepEqual([stream.status, stream.data, stream.error], [204, undefined, null])
      for (const status of [204, 205]) {
        const late = await api[`DELETE /late/${status}`]!()
        assert.deepEqual([late.status, late.error?.code], [status, 'bad_response'])
      }
    }
    const reset = await fetch(`${server.url}/b`, { method: 'DELETE' })
    assert.equal(reset.headers.get('content-length'), '0')
  } finally {
    await server.close()
  }
})

test('the app does not start with a status that does not fit', () => {
  const start = (options: object) => () =>
    createApp({ routes: [route.post('/x', options, () => 1)] })
  for (const status of [0, 199, 200.5, 300, 404, Number.NaN, '201']) {
    assert.throws(start({ status }), /POST \/x: "status" must be from 200 to 299/, String(status))
  }
  assert.throws(start({ status: 204, returns: User }), /POST \/x: a 204 has no body/)
  assert.doesNotThrow(start({ status: 299 }))
})

test('openapi shows the status of the route in place of 200', () => {
  const app = createApp({
    routes: [
      route.post('/users', { status: 201, returns: User }, () => ({ id: 1 })),
      route.delete('/users', { status: 204 }, () => {}),
      route.get('/users', () => 1),
      route.put('/users', { status: 207 }, () => 1),
    ],
  })
  const { post, delete: remove, get, put } = (app.openapi() as any).paths['/users']
  assert.deepEqual(Object.keys(post.responses), ['201', 'default'])
  assert.equal(post.responses[201].description, 'Created')
  assert.deepEqual(post.responses[201].content['application/json'].schema.required, ['id'])
  assert.deepEqual(remove.responses[204], { description: 'No Content' })
  assert.deepEqual(get.responses[200], { description: 'OK' })
  assert.deepEqual(put.responses[207], { description: 'Success' })
})
