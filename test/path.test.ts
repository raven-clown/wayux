import assert from 'node:assert/strict'
import { connect } from 'node:net'
import { test } from 'node:test'
import * as fc from 'fast-check'
import type { Source } from '../src/http/context.ts'
import { createApp, middleware, route } from '../src/index.ts'
import { listen } from '../src/runtime/listen.ts'
import { http } from './support/http.ts'

/** Answers what the middleware saw, then what the handler got. */
const echo = createApp({
  use: [middleware((c) => ({ seen: c.path }))],
  routes: [
    route.get('/files/:name', (c) => [(c as any).seen, c.params.name]),
    route.get('/disk/*', (c) => [(c as any).seen, c.params['*']]),
  ],
})
const ask = async (path: string) => (await http(echo, path)).json()

test('middleware sees one path, however the client writes it', async () => {
  assert.deepEqual(await ask('/files/report'), ['/files/report', 'report'])
  assert.deepEqual(await ask('/files/%72epor%74'), ['/files/report', 'report'])
  assert.deepEqual(await ask('/disk/%72eports/%6a%61n'), ['/disk/reports/jan', 'reports/jan'])
  assert.deepEqual(await ask('/files/%40me'), ['/files/@me', '@me'])
  assert.deepEqual(await ask('/files/caf%c3%a9'), ['/files/caf%C3%A9', 'caf\u00e9'])
})

test('a path keeps what would change its meaning', async () => {
  assert.deepEqual(await ask('/files/a%2fb'), ['/files/a%2Fb', 'a/b'])
  assert.deepEqual(await ask('/files/a%3fb%23c'), ['/files/a%3Fb%23c', 'a?b#c'])
  assert.deepEqual(await ask('/files/%2561'), ['/files/%2561', '%61'])
  assert.deepEqual(await ask('/files/a%20b%22'), ['/files/a%20b%22', 'a b"'])
  assert.deepEqual(await ask('/files/a%0ab%5c'), ['/files/a%0Ab%5C', 'a\nb\\'])
})

test('a wildcard refuses an encoded slash, because it could not be told from a real one', async () => {
  for (const path of ['/disk/reports%2fjan', '/disk/reports%5cjan', '/disk/..%2F..%5C']) {
    const response = await http(echo, path)
    assert.equal(response.status, 422, path)
    const { code, issues } = (await response.json()) as any
    assert.equal(code, 'invalid_request')
    assert.deepEqual(issues, [
      { in: 'params', path: ['*'], message: 'cannot contain an encoded slash or backslash' },
    ])
  }
})

test('encoded letters never lead to a route that the path as written does not have', async () => {
  const app = createApp({
    routes: [
      route.get('/login', () => 'login'),
      route.get('/my-page/info', () => 'info'),
      route.get('/a%40b', () => 'encoded'),
      route.get('/:page', (c) => `page:${c.params.page}`),
    ],
  })
  const ask = async (path: string) => {
    const response = await http(app, path)
    return response.ok ? response.text() : response.status
  }
  assert.equal(await ask('/login'), 'login')
  assert.equal(await ask('/%6cogin'), 404)
  assert.equal(await ask('/my-page/info'), 'info')
  assert.equal(await ask('/my%2dpage/info'), 404)
  assert.equal(await ask('/a%40b'), 'encoded')
  assert.equal(await ask('/hel%6co'), 'page:hello')
  assert.equal((await http(app, '/%6cogin', { method: 'POST' })).status, 404)
})

test('a route written with encoded letters gets no new paths', async () => {
  const app = createApp({
    routes: [
      route.get('/a%40b', () => 'encoded'),
      route.get('/my%2Dpage/:x', (c) => `my:${c.params.x}`),
      route.get('/:page', (c) => `page:${c.params.page}`),
    ],
  })
  const ask = async (path: string) => {
    const response = await http(app, path)
    return response.ok ? response.text() : response.status
  }
  assert.equal(await ask('/a%40b'), 'encoded')
  assert.equal(await ask('/a@b'), 404)
  assert.equal(await ask('/my%2Dpage/1'), 'my:1')
  assert.equal(await ask('/my-page/1'), 404)
  assert.equal(await ask('/other'), 'page:other')
})

test('a path that is written like its route is checked too', async () => {
  const seen: string[] = []
  const note = middleware((c) => void seen.push(`${c.path} ${c.search}`))
  const paths = ['/plain', '/a%40b', '/a"b', '/a/../b', '/a#b', '/a?b', '/:x'] as const
  const app = createApp({ use: [note], routes: paths.map((path) => route.get(path, () => path)) })
  const statuses: number[] = []
  for (const target of [...paths, '/plain?q=1']) {
    const source = { method: 'GET', target, header: () => null } as unknown as Source
    statuses.push((await app.handle(source)).status)
  }
  assert.deepEqual(seen, [
    '/plain ',
    '/a@b ',
    '/a%22b ',
    '/a/../b ',
    '/a#b ',
    '/a b',
    '/:x ',
    '/plain q=1',
  ])
  assert.deepEqual(statuses, [200, 200, 200, 400, 200, 200, 200, 200])
})

test('a broken percent sign never reaches a handler', async () => {
  for (const path of ['/files/%zz', '/files/%', '/files/%ff', '/disk/a/%7'])
    assert.equal((await http(echo, path)).status, 422, path)
  for (const path of ['/disk/%%37%30rivate', '/disk/%zz/%70rivate', '/files/%7%30'])
    assert.equal((await http(echo, path)).status, 400, path)
})

test('middleware never sees a code that the client did not send', async () => {
  const seen: string[] = []
  const note = middleware((c) => void seen.push(c.path))
  const app = createApp({ use: [note], routes: [route.get('/disk/*', () => 'file')] })
  for (const path of ['/disk/%%37%30rivate', '/disk/%7%30', '/disk/%2%35x'])
    assert.equal((await http(app, path)).status, 400, path)
  assert.deepEqual(seen, ['/disk/%%37%30rivate', '/disk/%7%30', '/disk/%2%35x'])
})

test('one path written in two ways stops the app at startup, whatever the methods', () => {
  const ok = () => 1
  const twins = [
    [route.get('/a@b', ok), route.post('/a%40b', ok)],
    [route.get('/x-y/:id', ok), route.delete('/x%2Dy/:name', ok)],
    [route.get('/x-y/*', ok), route.get('/x%2Dy/*', ok)],
  ]
  for (const routes of twins) assert.throws(() => createApp({ routes }), /written in two ways/)
  createApp({ routes: [route.get('/a%40b/:id', ok), route.delete('/a%40b/:name', ok)] })
})

test('a path as it came over the wire has one form too, or gets a 400', async () => {
  const send = async (target: string) => {
    const source = { method: 'GET', target, header: () => null } as unknown as Source
    const { status, body } = await echo.handle(source)
    return status === 200 ? JSON.parse(body as string) : status
  }
  assert.deepEqual(await send('/files/"<>^`{}|'), ['/files/%22%3C%3E%5E%60%7B%7D|', '"<>^`{}|'])
  assert.deepEqual(await send('/files/%3c%7b%7F'), ['/files/%3C%7B%7F', '<{\x7f'])
  assert.deepEqual(await send('/files/a\\b'), ['/files/a%5Cb', 'a\\b'])
  assert.equal(await send('/disk/a\\b'), 422)
  for (const path of ['/disk/x/..', '/disk/.', '/disk/%2e./x', '/disk/caf\u00e9', '/disk/\x7f'])
    assert.equal(await send(path), 400, path)
})

test('fuzz: the path and the params always say the same', async () => {
  const part = fc.constantFrom('%', '%2', '%25', '%2e', '.', '%2F', '7', '0', 'a', '%61', '/', '"')
  const tail = fc.array(part, { minLength: 1, maxLength: 8 }).map((parts) => parts.join(''))
  await fc.assert(
    fc.asyncProperty(tail, async (text) => {
      const response = await http(echo, `/disk/x${text}`)
      if (response.status !== 200) return
      const [path, value] = (await response.json()) as [string, string]
      if (path.startsWith('/disk/')) assert.equal(decodeURIComponent(path), `/disk/${value}`)
      assert.equal(((await ask(path)) as string[])[0], path)
    }),
  )
})

test('a check on the path covers every way to write it', async () => {
  const guard = middleware((c) => {
    if (c.path.startsWith('/disk/private/')) return new Response(null, { status: 403 })
    return {}
  })
  const app = createApp({ use: [guard], routes: [route.get('/disk/*', (c) => c.params['*'])] })
  const letters = fc.array(fc.constantFrom('plain', 'lower', 'upper'), {
    minLength: 7,
    maxLength: 7,
  })
  await fc.assert(
    fc.asyncProperty(letters, async (styles) => {
      const word = [...'private'].map((letter, i) => {
        const hex = letter.charCodeAt(0).toString(16)
        if (styles[i] === 'plain') return letter
        return `%${styles[i] === 'upper' ? hex.toUpperCase() : hex}`
      })
      assert.equal((await http(app, `/disk/${word.join('')}/key`)).status, 403)
    }),
  )
})

/** Writes the request line by hand, because `fetch` cleans the path. */
const sendRaw = (port: number, target: string, rest = 'HTTP/1.1\r\nHost: x') =>
  new Promise<string>((resolve, reject) => {
    const socket = connect(port, '127.0.0.1', () =>
      socket.write(`GET ${target} ${rest}\r\nConnection: close\r\n\r\n`),
    )
    let text = ''
    socket.on('data', (chunk) => {
      text += chunk
    })
    socket.on('error', reject)
    socket.on('close', () => resolve(text))
  })

test('a server refuses dots and fragments, or resolves them before middleware runs', async () => {
  const isNode = !('Bun' in globalThis || 'Deno' in globalThis)
  const listener = await listen(echo, 0, '127.0.0.1')
  try {
    for (const target of [
      '/disk/open/../private/key',
      '/disk/open/%2e%2E/private/key',
      '/disk/./private/%2e/key',
      '/../disk/private/key',
      '/disk/private/key#/../../open',
      '/disk/private/key#x',
    ]) {
      const text = await sendRaw(listener.port, target)
      if (isNode) assert.match(text, /^HTTP\/1.1 400 /, target)
      else assert.match(text, /\["\/disk\/private\/key","private\/key"\]/, target)
    }
    const text = await sendRaw(listener.port, '/disk/.a/..b/c.?d=/../e')
    assert.match(text, /\["\/disk\/.a\/..b\/c.",".a\/..b\/c."\]/)
    // Bun hands these over as they came when there is no usable Host header.
    for (const target of ['/disk/caf\u00e9/key', '/disk/open/../private/key'])
      assert.match(await sendRaw(listener.port, target, 'HTTP/1.0'), /^HTTP\/1.1 400 /, target)
  } finally {
    await listener.close()
  }
})
