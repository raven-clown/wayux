import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { test } from 'node:test'
import type { Context, Reply, Source } from '../src/http/context.ts'
import type { AnyMiddleware } from '../src/http/middleware.ts'
import { cors, createApp, middleware, requestId, route, serve, t } from '../src/index.ts'
import { toNodeHandler } from '../src/runtime/node.ts'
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

test('a hook that fails leaves the headers and the older hooks to the 500', async () => {
  const origin = 'https://shop.example'
  const ids = requestId()
  const runs: string[] = []
  const counted = middleware((c) => {
    c.after(() => void runs.push('older'))
  })
  const fails = middleware((c) => {
    c.after(() => {
      runs.push('failing')
      throw new Error('hook')
    })
  })
  const failsLater = middleware((c) => {
    c.after(async () => {
      runs.push('failing')
      throw new Error('hook')
    })
  })
  const strips = middleware((c) => {
    c.set('x-secret', '1')
    c.after(({ headers }) => {
      delete headers['x-secret']
    })
  })
  const headers = { 'x-request-id': 'late-1', origin }
  for (const broken of [fails, failsLater]) {
    for (const use of [
      [counted, ids, cors({ origin: [origin] }), broken, strips],
      [counted, broken, strips, cors({ origin: [origin] }), ids],
    ]) {
      runs.length = 0
      const app = createApp({
        ...quiet,
        use,
        routes: [
          route.get('/', (c) => {
            c.set('x-request-id', 'route-set')
            c.set('etag', '"v1"')
            return 'x'
          }),
        ],
      })
      const reply = await http(app, '/', { headers })
      assert.equal(reply.status, 500)
      assert.equal((await reply.json()).code, 'internal')
      assert.equal(reply.headers.get('x-request-id'), 'late-1')
      assert.equal(reply.headers.get('access-control-allow-origin'), origin)
      assert.equal(reply.headers.get('x-secret'), null)
      assert.equal(reply.headers.get('etag'), null)
      assert.deepEqual(runs, ['failing', 'older'])
    }
  }
})

test('a reply the runtime refuses still gives its id to the 500 and to onError', async () => {
  const ids = requestId()
  const seen: unknown[] = []
  const app = createApp({
    onError: (_, c) => void seen.push((c as { requestId?: string }).requestId),
    use: [ids],
    routes: [
      route.get('/status', (c) => {
        c.set('x-request-id', 'route-set')
        c.status = 99
        return 'x'
      }),
      route.get('/value', (c) => {
        c.set('x-late', 'fine')
        c.after(({ headers }) => {
          headers['x-late'] = 'a\nb'
        })
        return 'x'
      }),
      route.get('/name', (c) => {
        c.set('not a name', '1')
        return 'x'
      }),
      route.get('/used', async () => {
        const used = new Response('x', { headers: { 'x-from': 'elsewhere' } })
        await used.text()
        return used
      }),
    ],
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    for (const path of ['/status', '/value', '/name', '/used']) {
      const init = { headers: { 'x-request-id': `id${path}` } }
      for (const send of [() => http(app, path, init), () => fetch(server.url + path, init)]) {
        const reply = await send()
        assert.equal(reply.status, 500, path)
        assert.equal((await reply.json()).code, 'internal', path)
        assert.equal(reply.headers.get('x-request-id'), `id${path}`)
        assert.equal(reply.headers.get('x-late'), null)
        assert.equal(reply.headers.get('x-from'), null)
        assert.deepEqual(seen.splice(0), [`id${path}`])
      }
    }
  } finally {
    await server.close()
  }
})

test('a header about the body does not break the 500, thrown or refused', async () => {
  const app = createApp({
    ...quiet,
    routes: [
      route.get('/:how', { params: { how: t.string() } }, (c) => {
        c.set('trailer', 'x-sum')
        c.set('transfer-encoding', 'chunked')
        if (c.params.how === 'thrown') throw new Error('x')
        c.status = 99
        return 'x'
      }),
    ],
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    for (const how of ['thrown', 'refused']) {
      const reply = await fetch(`${server.url}/${how}`)
      assert.equal(reply.status, 500, how)
      assert.equal((await reply.json()).code, 'internal', how)
    }
  } finally {
    await server.close()
  }
})

test('a late error gets what the app sets for it, and nothing from the reply it replaces', async () => {
  const origin = 'https://shop.example'
  const late = (hook: (c: Context, reply: Reply) => void) =>
    middleware((c) => c.after((reply) => hook(c as Context, reply)))
  const refuse = late((_, reply) => {
    reply.status = 99
  })
  const crash = late(() => {
    throw new Error('hook')
  })
  const get = async (use: AnyMiddleware[], onError = (_: unknown, _c: unknown) => {}) => {
    const app = createApp({
      onError,
      use,
      routes: [
        route.get('/', (c) => {
          c.cookie('own', '1')
          return new Response('x', { headers: { 'set-cookie': 'upstream=1', 'x-from': 'it' } })
        }),
      ],
    })
    return http(app, '/', { headers: { origin } })
  }

  const busy = middleware({ errors: { busy: 503 } }, (c) => {
    c.after(() => {
      c.set('retry-after', '5')
      throw c.fail('busy')
    })
  })
  const declared = await get([busy])
  assert.equal(declared.status, 503)
  assert.equal(declared.headers.get('retry-after'), '5')

  for (const broken of [refuse, crash]) {
    const reply = await get([broken, cors({ origin: [origin] })], (_, c) => {
      ;(c as Context).set('x-error-id', 'e1')
      ;(c as Context).set('not a name', '1')
    })
    assert.equal(reply.status, 500)
    assert.equal(reply.headers.get('x-error-id'), 'e1')
    assert.equal(reply.headers.get('access-control-allow-origin'), origin)
    assert.equal(reply.headers.get('vary'), 'Origin')
    assert.deepEqual(reply.headers.getSetCookie(), [
      'own=1; Path=/; HttpOnly; Secure; SameSite=Lax',
    ])
    assert.equal(reply.headers.get('x-from'), null)

    const asText = late((_, { headers }) => {
      headers['set-cookie'] = 'a=1; Path=/'
    })
    assert.deepEqual((await get([broken, asText])).headers.getSetCookie(), [])

    const asList = late((_, { headers }) => {
      headers.vary = [headers.vary as string, 'Accept']
    })
    const listed = await get([broken, asList, cors({ origin: [origin] })])
    assert.equal(listed.headers.get('vary'), 'Origin, Accept')
    const addsVary = late((c) => c.set('vary', 'Accept-Language'))
    const onError = (_: unknown, c: unknown) => {
      if (broken === refuse) (c as Context).set('vary', 'Accept-Language')
    }
    const added = await get([broken, addsVary, cors({ origin: [origin] })], onError)
    assert.equal(added.headers.get('vary'), 'Origin, Accept-Language')
  }

  // As on a reply that works, `c.set` is too late in a hook that does not fail.
  const tooLate = late((c) => c.set('x-too-late', '1'))
  assert.equal((await get([refuse, tooLate])).headers.get('x-too-late'), null)
})

test('a refused reply never stops a Node server, however odd it is', async () => {
  const app = createApp({
    ...quiet,
    routes: [
      route.get('/hole', (c) => {
        c.set('x-a', '1')
        c.after((reply) => {
          reply.headers['x-a'] = new Array(1)
          reply.status = 99
        })
        return 'x'
      }),
      route.get('/none', (c) => {
        c.after((reply) => {
          reply.headers = null as unknown as Reply['headers']
        })
        return 'x'
      }),
      route.get('/thrown', () => {
        throw new Error('x')
      }),
    ],
  })
  const own = { ...app, handle: () => ({ status: 99, headers: {}, body: 'x' }) }
  const frozen: typeof app = { ...app, handle: (source) => app.handle(Object.freeze(source)) }
  const copied: typeof app = {
    ...app,
    handle: ({ method, target, request, signal, ip }) =>
      app.handle({
        ...{ method, target, request, signal, ip },
        header: () => null,
        bytes: async () => new Uint8Array(),
      }),
  }
  const wrap = (more: ProxyHandler<Source>): typeof app => ({
    ...app,
    handle: (source) =>
      app.handle(
        new Proxy(source, {
          get(target, key) {
            const value = Reflect.get(target, key)
            return typeof value === 'function' ? value.bind(target) : value
          },
          ...more,
        }),
      ),
  })
  const proxied = wrap({})
  const readOnly = wrap({ set: () => false })
  const broken: typeof app = {
    ...app,
    _unsendable: () => ({ status: 99, headers: {}, body: null }),
  }
  const noValue = createApp({
    onError: (error, c) => {
      ;(c as Context).set('x-error-id', (error as { id: string }).id)
      ;(c as Context).set('set-cookie', (error as { id: string }).id)
    },
    routes: app.routes,
  })
  for (const [name, one, path] of [
    ['a hole in a list', app, '/hole'],
    ['no headers', app, '/none'],
    ['another handle', own, '/'],
    ['a frozen source', frozen, '/hole'],
    ['another source', copied, '/hole'],
    ['a proxy of the source', proxied, '/hole'],
    ['a read-only proxy', readOnly, '/hole'],
    ['a refused 500 before it', broken, '/thrown'],
    ['no value, thrown', noValue, '/thrown'],
    ['no value, refused', noValue, '/hole'],
  ] as const) {
    const server = createServer(toNodeHandler(one))
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const { port } = server.address() as AddressInfo
    try {
      // Nothing is left to send, so the client sees a cut connection.
      if (one === broken) await assert.rejects(fetch(`http://127.0.0.1:${port}/hole`))
      const reply = await fetch(`http://127.0.0.1:${port}${path}`)
      assert.equal(reply.status, 500, name)
      assert.equal((await reply.json()).code, 'internal', name)
    } finally {
      server.close()
    }
  }
})

test('a failing hook on a route that sends the request body back gives a 500', async () => {
  const app = createApp({
    ...quiet,
    routes: [
      route.post('/', (c) => {
        c.after(async () => {
          await 1
          throw new Error('hook')
        })
        return new Response(c.req.body)
      }),
    ],
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    for (let i = 0; i < 2; i++) {
      const reply = await fetch(server.url, { method: 'POST', body: 'hello' })
      assert.equal(reply.status, 500)
      assert.equal((await reply.json()).code, 'internal')
    }
  } finally {
    await server.close()
  }
})

test('any number of failing hooks still ends in one 500', async () => {
  let runs = 0
  const app = createApp({
    ...quiet,
    routes: [
      route.get('/', (c) => {
        for (let i = 0; i < 20_000; i++) {
          c.after(() => {
            runs++
            throw new Error('hook')
          })
        }
        return 'x'
      }),
    ],
  })
  assert.equal((await http(app, '/')).status, 500)
  assert.equal(runs, 20_000)
})

test('an onError that adds failing hooks runs them once, and the 500 still goes out', async () => {
  for (const isAsync of [false, true]) {
    let added = 0
    let runs = 0
    const app = createApp({
      onError: (_, c) => {
        // Only a limit for this test, so it fails where it would go on for ever.
        if (++added > 50) return
        ;(c as Context).after(() => {
          runs++
          if (isAsync) return Promise.reject(new Error('hook'))
          throw new Error('hook')
        })
      },
      routes: [
        route.get('/', () => {
          throw new Error('x')
        }),
      ],
    })
    const reply = await http(app, '/')
    assert.equal(reply.status, 500)
    assert.equal((await reply.json()).code, 'internal')
    assert.deepEqual([runs, added], [1, 2])
  }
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
