import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createApp, middleware, requestId, route } from '../src/index.ts'
import { http, quiet } from './support/http.ts'

test('middleware: order, once each, sync and async, early stop, after hooks on errors', async () => {
  const log: string[] = []
  const a = middleware(() => {
    log.push('a')
    return { a: 1 }
  })
  const b = middleware({ use: [a] }, async (c) => {
    log.push('b')
    c.after((r) => {
      r.headers['x-b'] = String(r.status)
    })
    return { b: c.a + 1 }
  })
  const stop = middleware(() => new Response('stopped', { status: 418, headers: { 'x-s': '1' } }))
  const app = createApp({
    ...quiet,
    routes: [
      route.with(b, a).get('/sum', (c) => ({ sum: c.a + c.b })),
      route.with(b).get('/boom', () => {
        throw new Error('x')
      }),
      route.with(b, stop).get('/stop', () => 'never'),
      route.with(middleware(() => ({ params: 1 }))).get('/clash', () => 1),
      route
        .with(
          middleware((c) => {
            c.after(() => {
              throw new Error('hook')
            })
          }),
        )
        .get('/hook', () => 1),
    ],
  })
  assert.deepEqual(await (await http(app, '/sum')).json(), { sum: 3 })
  assert.deepEqual(log, ['a', 'b'])
  assert.equal((await http(app, '/boom')).headers.get('x-b'), '500')
  const stopped = await http(app, '/stop')
  assert.equal(await stopped.text(), 'stopped')
  assert.equal(stopped.headers.get('x-b'), '418')
  assert.equal(stopped.headers.get('x-s'), '1')
  assert.equal((await http(app, '/clash')).status, 500)
  assert.equal((await http(app, '/hook')).status, 500)
})

test('requestId: keeps a usable id, replaces a bad one, covers errors and 404s', async () => {
  const ids = requestId()
  const app = createApp({
    ...quiet,
    use: [ids],
    routes: [
      route.with(ids).get('/id', (c) => c.requestId),
      route.get('/boom', () => {
        throw new Error('x')
      }),
      route.get('/own', () => new Response('own')),
    ],
  })
  const kept = await http(app, '/id', { headers: { 'x-request-id': 'abc-123' } })
  assert.equal(kept.headers.get('x-request-id'), 'abc-123')
  assert.equal(await kept.text(), 'abc-123')

  const made = await http(app, '/id')
  const madeId = made.headers.get('x-request-id')
  assert.ok(madeId)
  assert.equal(await made.text(), madeId)
  assert.notEqual((await http(app, '/id')).headers.get('x-request-id'), madeId)

  for (const bad of ['', 'has space', 'x'.repeat(129), 'caf\xe9']) {
    const replaced = await http(app, '/id', { headers: { 'x-request-id': bad } })
    assert.notEqual(replaced.headers.get('x-request-id'), bad)
    assert.ok(replaced.headers.get('x-request-id'))
  }
  const longest = 'x'.repeat(128)
  assert.equal(
    (await http(app, '/id', { headers: { 'x-request-id': longest } })).headers.get('x-request-id'),
    longest,
  )

  assert.equal(
    (await http(app, '/boom', { headers: { 'x-request-id': 'err-1' } })).headers.get(
      'x-request-id',
    ),
    'err-1',
  )
  const missing = await http(app, '/nope', { headers: { 'x-request-id': 'lost-1' } })
  assert.equal(missing.status, 404)
  assert.equal(missing.headers.get('x-request-id'), 'lost-1')
  assert.equal(
    (await http(app, '/own', { headers: { 'x-request-id': 'own-1' } })).headers.get('x-request-id'),
    'own-1',
  )
})

test('requestId: the header name is an option', async () => {
  const ids = requestId({ header: 'x-correlation-id' })
  const app = createApp({
    ...quiet,
    use: [ids],
    routes: [route.with(ids).get('/id', (c) => c.requestId)],
  })
  const reply = await http(app, '/id', { headers: { 'x-correlation-id': 'corr-1' } })
  assert.equal(reply.headers.get('x-correlation-id'), 'corr-1')
  assert.equal(reply.headers.get('x-request-id'), null)
  assert.equal(await reply.text(), 'corr-1')
  assert.throws(() => requestId({ header: 'not a header' }), /not a header name/)
})

test('requestId: two instances still agree, and the hook wins over the route', async () => {
  const appIds = requestId()
  const routeIds = requestId()
  const app = createApp({
    ...quiet,
    use: [appIds],
    routes: [
      route.with(routeIds).get('/id', (c) => c.requestId),
      route.with(appIds).get('/own-header', (c) => {
        c.set('x-request-id', 'route-set')
        return c.requestId
      }),
    ],
  })
  const reply = await http(app, '/id')
  assert.ok(reply.headers.get('x-request-id'))
  assert.equal(await reply.text(), reply.headers.get('x-request-id'))

  const own = await http(app, '/own-header', { headers: { 'x-request-id': 'kept-1' } })
  assert.equal(own.headers.get('x-request-id'), 'kept-1')
})

test('requestId: two header names keep what the client sent', async () => {
  const app = createApp({
    ...quiet,
    use: [requestId()],
    routes: [route.with(requestId({ header: 'x-trace' })).get('/id', (c) => c.requestId)],
  })
  const send = async (headers: Record<string, string>) => {
    const reply = await http(app, '/id', { headers })
    return [reply.headers.get('x-request-id'), reply.headers.get('x-trace'), await reply.text()]
  }
  assert.deepEqual(await send({ 'x-request-id': 'a' }), ['a', 'a', 'a'])
  assert.deepEqual(await send({ 'x-request-id': 'a', 'x-trace': 'b' }), ['a', 'b', 'b'])
  const [id, trace, seen] = await send({})
  assert.ok(id)
  assert.deepEqual([trace, seen], [id, id])
})
