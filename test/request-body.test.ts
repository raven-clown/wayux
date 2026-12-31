import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { type AddressInfo, connect } from 'node:net'
import { test } from 'node:test'
import { type App, createApp, middleware, route, serve, t } from '../src/index.ts'
import { toNodeHandler } from '../src/runtime/node.ts'
import { json, quiet } from './support/http.ts'
import { until } from './support/until.ts'

/** Runs `check` against `serve`, then against the handler for an existing Node server. */
async function onBoth(app: App<any>, check: (url: string) => Promise<void>) {
  const own = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    await check(own.url)
  } finally {
    await own.close()
  }
  const server = createServer(toNodeHandler(app))
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  try {
    await check(`http://127.0.0.1:${(server.address() as AddressInfo).port}`)
  } finally {
    server.closeAllConnections()
    server.close()
  }
}

const post = (url: string, body: BodyInit) =>
  fetch(url, {
    method: 'POST',
    body,
    duplex: 'half',
    signal: AbortSignal.timeout(5_000),
  } as RequestInit)

/** The same text without a content-length, with a pause in the middle. */
const inPieces = (text: string) =>
  new ReadableStream({
    async start(controller) {
      controller.enqueue(new TextEncoder().encode(text.slice(0, 2)))
      await new Promise((resolve) => setTimeout(resolve, 20))
      controller.enqueue(new TextEncoder().encode(text.slice(2)))
      controller.close()
    },
  })

const closers = [
  route.post('/refused', (c) => {
    c.after(async (reply) => {
      reply.status = 99
    })
    return new Response(c.req.body)
  }),
  route.post('/refused-later', (c) => {
    c.after(async (reply) => {
      await new Promise((resolve) => setTimeout(resolve, 20))
      reply.status = 99
    })
    return new Response(c.req.body)
  }),
  route.post('/hook', (c) => {
    c.after(async () => {
      await 1
      throw new Error('hook')
    })
    return new Response(c.req.body)
  }),
  route.post('/empty', (c) => {
    c.after(async (reply) => {
      reply.status = 204
    })
    return new Response(c.req.body)
  }),
  route.post('/own', async (c) => {
    const { body } = c.req
    await 1
    await body!.cancel()
    return 'closed'
  }),
]
const STATUS = { refused: 500, 'refused-later': 500, hook: 500, empty: 204, own: 200 }

// The server answers before it has the whole body and closes the connection. A client that still
// sends may see that before the answer.
const isAnswered = (url: string, body: BodyInit, status: number) =>
  post(url, body).then(
    (reply) => reply.status === status,
    (error) => error.name !== 'TimeoutError',
  )

test('a request body can be closed at any moment, and the reply still goes out', async () => {
  const echo = route.post('/echo', (c) => new Response(c.req.body))
  const app = createApp({ ...quiet, routes: [...closers, echo] })
  await onBoth(app, async (url) => {
    for (const [path, status] of Object.entries(STATUS)) {
      const reply = await post(`${url}/${path}`, 'hello')
      assert.equal(reply.status, status, path)
      await reply.text()
      for (const body of [inPieces('hello'), 'x'.repeat(50_000), inPieces('x'.repeat(50_000))]) {
        assert.ok(await isAnswered(`${url}/${path}`, body, status), path)
      }
      assert.equal(await (await post(`${url}/echo`, 'after')).text(), 'after', path)
    }
  })
})

test('a large upload that nobody reads ends, and the server stays up', async () => {
  const echo = route.post('/echo', (c) => new Response(c.req.body))
  const app = createApp({ ...quiet, routes: [...closers, echo] })
  const large = 'x'.repeat(5_000_000)
  await onBoth(app, async (url) => {
    for (const [path, status] of Object.entries(STATUS)) {
      assert.ok(await isAnswered(`${url}/${path}`, large, status), path)
    }
    assert.equal(await (await post(`${url}/echo`, 'after')).text(), 'after')
  })
})

test('a request body arrives whole, however large or slow', async () => {
  const app = createApp({
    ...quiet,
    routes: [
      route.post('/echo', (c) => new Response(c.req.body)),
      route.post('/late', async (c) => {
        const { req } = c
        await new Promise((resolve) => setTimeout(resolve, 30))
        return await req.text()
      }),
    ],
  })
  const large = Array.from({ length: 300_000 }, (_, i) => i).join()
  await onBoth(app, async (url) => {
    for (const path of ['/echo', '/late']) {
      for (const text of ['', 'hello', large]) {
        assert.ok((await (await post(url + path, text)).text()) === text, `${path} ${text.length}`)
        const pieces = await post(url + path, inPieces(text))
        assert.ok((await pieces.text()) === text, `${path} ${text.length} in pieces`)
      }
    }
  })
})

test('an upload that is cut short is an error for the handler, and nothing when it is closed', async () => {
  const errors: unknown[] = []
  let started = 0
  const app = createApp({
    ...quiet,
    routes: [
      route.post('/read', async (c) => {
        const text = c.req.text()
        started++
        return await text.catch((error) => {
          errors.push(error)
          throw error
        })
      }),
      route.post('/closed', async (c) => {
        await c.req.body!.cancel()
        started++
        await new Promise((resolve) => c.signal.addEventListener('abort', resolve))
        return 'x'
      }),
    ],
  })
  await onBoth(app, async (url) => {
    for (const [path, expected] of [
      ['/closed', 0],
      ['/read', 1],
    ] as const) {
      errors.length = 0
      started = 0
      const socket = connect(Number(new URL(url).port), '127.0.0.1')
      socket.on('error', () => {})
      socket.write(`POST ${path} HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nhello`)
      await until(() => started === 1)
      socket.destroy()
      await until(() => errors.length === expected)
    }
  })
})

test('a middleware may look at the request before the route reads a large body', async () => {
  const look = middleware((c) => void c.req.headers.get('x-any'))
  const lookAndWait = middleware(async (c) => {
    c.req.headers.get('x-any')
    await new Promise((resolve) => setTimeout(resolve, 20))
  })
  const close = middleware(async (c) => {
    await c.req.body!.cancel()
  })
  const body = { body: { text: t.string() } }
  const app = createApp({
    ...quiet,
    routes: [
      route.with(look).post('/look', body, (c) => c.body.text.length),
      route.with(lookAndWait).post('/wait', body, (c) => c.body.text.length),
      route.with(close).post('/close', body, (c) => c.body.text.length),
    ],
  })
  await onBoth(app, async (url) => {
    for (const size of [5, 500_000]) {
      const send = (path: string) =>
        fetch(url + path, {
          ...json({ text: 'x'.repeat(size) }),
          signal: AbortSignal.timeout(5_000),
        })
      assert.equal(await (await send('/look')).json(), size)
      assert.equal(await (await send('/wait')).json(), size)
    }
    const closed = await fetch(`${url}/close`, {
      ...json({ text: 'x' }),
      signal: AbortSignal.timeout(5_000),
    })
    assert.equal(closed.status, 500)
  })
})

test('a middleware may read a clone of the request, or drop it, and the route gets the body', async () => {
  const body = { body: { text: t.string() } }
  const pause = () => new Promise((resolve) => setTimeout(resolve, 20))
  const clones = {
    '/drop': middleware((c) => void c.req.clone()),
    '/drop-and-wait': middleware(async (c) => {
      c.req.clone()
      await pause()
    }),
    '/read': middleware(async (c) => {
      const copy = (await c.req.clone().json()) as { text: string }
      return { copied: copy.text.length }
    }),
  }
  const app = createApp({
    ...quiet,
    bodyLimit: 1_000_000,
    routes: Object.entries(clones).map(([path, use]) =>
      route.with(use).post(path as `/${string}`, body, (c) => c.body.text.length),
    ),
  })
  await onBoth(app, async (url) => {
    for (const path of Object.keys(clones)) {
      const send = (size: number) =>
        fetch(url + path, {
          ...json({ text: 'x'.repeat(size) }),
          signal: AbortSignal.timeout(5_000),
        })
      for (const size of [5, 500_000]) {
        assert.equal(await (await send(size)).text(), String(size), `${path} ${size}`)
      }
      const tooLarge = await send(1_000_000).then(
        (reply) => reply.status,
        (error) => (error.name === 'TimeoutError' ? 'no end' : 413),
      )
      assert.equal(tooLarge, 413, path)
    }
  })
})

test('a route that does not read holds a large upload back', async () => {
  let release = () => {}
  const held = new Promise<void>((resolve) => {
    release = resolve
  })
  const app = createApp({
    routes: [
      route.post('/', async (c) => {
        const { req } = c
        await held
        return { size: (await req.arrayBuffer()).byteLength }
      }),
    ],
  })
  const server = createServer(toNodeHandler(app))
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const PIECES = 64
  let sent = 0
  const body = new ReadableStream({
    pull(controller) {
      if (sent === PIECES) return controller.close()
      sent++
      controller.enqueue(new Uint8Array(1_000_000))
    },
  })
  try {
    const reply = post(`http://127.0.0.1:${(server.address() as AddressInfo).port}`, body)
    let last = 0
    let quietChecks = 0
    await until(() => {
      quietChecks = sent > 0 && sent === last ? quietChecks + 1 : 0
      last = sent
      return quietChecks === 20
    })
    assert.ok(sent > 0 && sent < PIECES, `${sent} of ${PIECES} pieces were taken`)
    release()
    assert.deepEqual(await (await reply).json(), { size: PIECES * 1_000_000 })
  } finally {
    server.closeAllConnections()
    server.close()
  }
})

test('a request body that something else already read is an error, not an empty one', async () => {
  const errors: unknown[] = []
  const handle = toNodeHandler(
    createApp({
      routes: [route.post('/', (c) => c.req.text())],
      onError: (error) => void errors.push(error),
    }),
  )
  const server = createServer(async (input, out) => {
    for await (const _ of input);
    handle(input, out)
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  try {
    const reply = await post(`http://127.0.0.1:${(server.address() as AddressInfo).port}`, 'hello')
    assert.equal(reply.status, 500)
    assert.match(String(errors[0]), /Something read the request body/)
  } finally {
    server.closeAllConnections()
    server.close()
  }
})

test('the stream of a reply is closed when an after hook fails', async () => {
  let closed = 0
  const app = createApp({
    ...quiet,
    routes: [
      route.get('/:how', (c) => {
        c.after(() => {
          if (c.path === '/sync') throw new Error('hook')
          return Promise.reject(new Error('hook'))
        })
        return new Response(new ReadableStream({ cancel: () => void closed++ }))
      }),
    ],
  })
  await onBoth(app, async (url) => {
    closed = 0
    assert.equal((await fetch(`${url}/sync`)).status, 500)
    assert.equal((await fetch(`${url}/async`)).status, 500)
    assert.equal(closed, 2)
  })
})

test('a status of 1xx is no answer, so the client gets a 500', async () => {
  const errors: unknown[] = []
  const app = createApp({
    onError: (error) => void errors.push(error),
    routes: [
      route.get('/:status', (c) => {
        c.status = Number(c.path.slice(1))
        return 'x'
      }),
    ],
  })
  await onBoth(app, async (url) => {
    errors.length = 0
    for (const status of [100, 101, 103, 199]) {
      const reply = await fetch(`${url}/${status}`, { signal: AbortSignal.timeout(2_000) })
      assert.equal(reply.status, 500, String(status))
    }
    assert.equal(errors.length, 4)
  })
})
