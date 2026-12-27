import assert from 'node:assert/strict'
import { type IncomingHttpHeaders, request } from 'node:http'
import { connect } from 'node:net'
import { test } from 'node:test'
import { cors, createApp, middleware, route, serve, t } from '../src/index.ts'
import { listen } from '../src/runtime/listen.ts'

// Bun finds these paths by itself. They have to act like all other paths.
const PATHS = ['/fixed', '/open/1']

async function start() {
  const errors: unknown[] = []
  const seen: string[] = []
  const note = middleware((c) => {
    seen.push(`${c.method} ${c.path}?${c.search}`)
    return { by: 'note' }
  })
  const { get, post } = route.with(note)
  const routesFor = (path: '/fixed' | '/open/:id') => [
    get(path, { query: { full: t.optional(t.string(), 'no') } }, (c) => c.query.full),
    post(path, { body: { name: t.string() } }, (c) => ({ name: c.body.name, by: c.by })),
  ]
  const app = createApp({
    use: [note, cors({ origin: ['https://a.example'] })],
    onError: (error) => void errors.push(error),
    routes: [
      ...routesFor('/fixed'),
      ...routesFor('/open/:id'),
      route.get('/break', () => {
        throw new Error('secret')
      }),
    ],
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  return { server, errors, seen }
}

test('a fixed path has the same query, body, middleware and headers as any other path', async () => {
  const { server, seen, errors } = await start()
  const call = (path: string, init?: RequestInit) => fetch(server.url + path, init)
  try {
    for (const path of PATHS) {
      seen.length = 0
      const plain = await call(path)
      assert.equal(await plain.text(), 'no')
      assert.equal(plain.headers.get('content-type'), 'text/plain;charset=utf-8')
      assert.equal(plain.headers.get('vary'), 'Origin')
      assert.equal(await (await call(`${path}?full=a%20b&x=1`)).text(), 'a b')

      const headers = { 'content-type': 'application/json' }
      const saved = await call(path, { method: 'POST', headers, body: '{"name":"a"}' })
      assert.deepEqual(await saved.json(), { name: 'a', by: 'note' })
      assert.equal((await call(path, { method: 'POST', headers, body: '{}' })).status, 422)
      assert.deepEqual(seen, [
        `GET ${path}?`,
        `GET ${path}?full=a%20b&x=1`,
        `POST ${path}?`,
        `POST ${path}?`,
      ])
    }
    assert.deepEqual(errors, [])
  } finally {
    await server.close()
  }
})

test('a fixed path answers HEAD, preflight, 404, 405 and errors like any other path', async () => {
  const { server, errors } = await start()
  const call = (path: string, init?: RequestInit) => fetch(server.url + path, init)
  try {
    for (const path of PATHS) {
      const head = await call(path, { method: 'HEAD' })
      assert.equal(head.status, 200)
      assert.equal(await head.text(), '')

      const origin = 'https://a.example'
      const headers = { origin, 'access-control-request-method': 'POST' }
      const preflight = await call(path, { method: 'OPTIONS', headers })
      assert.equal(preflight.status, 204)
      assert.equal(preflight.headers.get('access-control-allow-origin'), origin)

      const refused = await call(path, { method: 'DELETE' })
      assert.equal(refused.status, 405)
      assert.equal(refused.headers.get('allow'), 'HEAD, GET, POST')
      assert.equal((await call(`${path}/`)).status, 404)
    }
    const broken = await call('/break')
    assert.equal(broken.status, 500)
    assert.doesNotMatch(await broken.text(), /secret/)
    assert.equal(errors.length, 1)
  } finally {
    await server.close()
  }
})

/** `fetch` always adds a Host and cleans the path, so this writes the request by hand. */
const sendRaw = (port: number, head: string) =>
  new Promise<void>((resolve, reject) => {
    const socket = connect(port, '127.0.0.1', () => socket.write(`${head}\r\n\r\n`))
    socket.resume()
    socket.on('error', reject)
    socket.on('close', () => resolve())
  })

test('on Bun and Deno, a path with dots goes to the same route as in app.fetch', async () => {
  if (!('Bun' in globalThis || 'Deno' in globalThis)) return
  const seen: string[] = []
  const note = (c: { route: string | undefined }) => void seen.push(c.route!)
  const app = createApp({ routes: [route.get('/a/../b', note), route.get('/b', note)] })
  const listener = await listen(app, 0, '127.0.0.1')
  try {
    await app.fetch(new Request('http://x/a/../b'))
    await sendRaw(listener.port, 'GET /a/../b HTTP/1.1\r\nHost: x\r\nConnection: close')
    assert.deepEqual(seen, ['/b', '/b'])
  } finally {
    await listener.close()
  }
})

test('a request without a Host header keeps its path and query', async () => {
  const seen: string[] = []
  const note = (c: { path: string; search: string }) => void seen.push(`${c.path}?${c.search}`)
  const app = createApp({ routes: [route.get('/fixed', note), route.get('/open/:id', note)] })
  const listener = await listen(app, 0, '127.0.0.1')
  try {
    for (const path of PATHS) {
      await sendRaw(listener.port, `GET ${path}?next=http://a.example/b?c=1 HTTP/1.0`)
    }
    assert.deepEqual(
      seen,
      PATHS.map((path) => `${path}?next=http://a.example/b?c=1`),
    )
  } finally {
    await listener.close()
  }
})

test('a fixed path asks clients to close the connection while the server drains', async () => {
  const text = () => 'ok'
  const app = createApp({ routes: [route.get('/fixed', text), route.get('/open/:id', text)] })
  const listener = await listen(app, 0, '127.0.0.1')
  const headersOf = (path: string) =>
    new Promise<IncomingHttpHeaders>((resolve, reject) => {
      const headers = { connection: 'keep-alive' }
      const url = `http://127.0.0.1:${listener.port}${path}`
      request(url, { agent: false, headers }, (reply) => {
        reply.resume()
        reply.on('end', () => resolve(reply.headers))
      })
        .on('error', reject)
        .end()
    })
  try {
    for (const path of PATHS) assert.notEqual((await headersOf(path)).connection, 'close')
    listener.drain()
    for (const path of PATHS) {
      const headers = await headersOf(path)
      assert.equal(headers.connection, 'close')
      assert.equal(headers['content-type'], 'text/plain;charset=utf-8')
    }
  } finally {
    await listener.close()
  }
})

test('on Bun and Deno, a fetch that wraps the one of the app sees every path', async () => {
  if (!('Bun' in globalThis || 'Deno' in globalThis)) return
  const app = createApp({ routes: [route.get('/fixed', () => 'open')] })
  const fetchOrStop = (request: Request) =>
    request.headers.has('x-key') ? app.fetch(request) : new Response(null, { status: 401 })
  const listener = await listen({ ...app, fetch: fetchOrStop }, 0, '127.0.0.1')
  const url = `http://127.0.0.1:${listener.port}/fixed`
  try {
    assert.equal((await fetch(url)).status, 401)
    assert.equal((await fetch(url, { headers: { 'x-key': '1' } })).status, 200)
  } finally {
    await listener.close()
  }
})
