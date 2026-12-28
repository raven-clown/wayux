// Runs the published package on one runtime: HTTP, validation, streams, events, shutdown.
import assert from 'node:assert/strict'
import {
  bearer,
  createApp,
  createBus,
  defineModule,
  event,
  group,
  memoryBroker,
  on,
  redirect,
  route,
  serve,
  t,
} from 'wayux'
import { createClient } from 'wayux/client'

const Added = event('added', { n: t.int() })
const bus = createBus(memoryBroker())
let total = 0
let stopped = 0
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const counter = defineModule('counter', {
  routes: [
    route.post('/add', { body: { n: t.int() }, returns: { n: t.int() } }, async (c) => {
      await bus.publish(Added, c.body, { from: c })
      c.set('set-cookie', 'a=1')
      return { n: c.body.n, secret: 1 }
    }),
    route.get('/count/:n', { params: { n: t.int() } }, async function* (c) {
      for (let i = 0; i < c.params.n; i++) yield i
    }),
    // Bun cuts connections that are quiet for 10 seconds, give or take 4.
    route.get('/quiet', async function* () {
      yield 1
      await sleep(16_000)
      yield 2
    }),
    route.get('/text', () => 'hi'),
    route.get('/old', () => redirect('/text', 301)),
    route.get('/visit', { cookies: { seen: t.optional(t.int(), 0) } }, (c) => {
      c.cookie('seen', String(c.cookies.seen + 1))
      c.cookie('old', null)
      return c.cookies.seen
    }),
    route.post(
      '/files',
      { body: { title: t.string(), files: t.array(t.file({ max: 99, types: ['png', 'gif'] })) } },
      ({ body }) => body.files.map((file) => [body.title, file.name, file.size, file.type]),
    ),
    group('/in', [bearer((token) => token === 'good')], (r) => [r.get('/me', () => 'me')]),
    route.get('/slow', async () => {
      await sleep(16_000)
      return 'done'
    }),
    route.get('/endless', async function* () {
      yield 1
      await sleep(600_000)
    }),
  ],
  stop: () => {
    stopped++
  },
  consumers: [
    on(Added, ({ n }) => {
      total += n
    }),
  ],
})

const app = createApp({ bus, modules: [counter], docs: { title: 'Smoke', version: '1' } })
const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false, grace: 500 })
const api = createClient(server.url)

const added = await api['POST /add']({ body: { n: 2 } })
assert.deepEqual(added.data, { n: 2 })
assert.equal((await api['POST /add']({ body: { n: 'x' } })).error.code, 'invalid_request')
const seen = []
for await (const n of (await api['GET /count/:n']({ params: { n: 3 } })).data) seen.push(n)
assert.deepEqual(seen, [0, 1, 2])
assert.equal((await fetch(`${server.url}/openapi.json`)).status, 200)
const text = await fetch(`${server.url}/text`)
assert.equal(text.headers.get('content-type'), 'text/plain;charset=utf-8')
assert.equal(await text.text(), 'hi')

const old = await fetch(`${server.url}/old`, { redirect: 'manual' })
await old.body?.cancel()
assert.deepEqual([old.status, old.headers.get('location')], [301, '/text'])
assert.equal((await api['GET /old']()).data, 'hi')
const visit = await fetch(`${server.url}/visit`, { headers: { cookie: 'a=b; seen=4' } })
assert.equal(await visit.json(), 4)
assert.deepEqual(visit.headers.getSetCookie(), [
  'seen=5; Path=/; HttpOnly; Secure; SameSite=Lax',
  'old=; Max-Age=0; Path=/; HttpOnly; Secure; SameSite=Lax',
])
const png = new Blob([new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])])
const upload = (files) => api['POST /files']({ body: { title: 'a', files } })
const saved = await upload([new File([png], 'a.txt', { type: 'text/plain' }), new Blob(['GIF89a'])])
assert.deepEqual(saved.data, [
  ['a', 'a.txt', 8, 'image/png'],
  ['a', 'blob', 6, 'image/gif'],
])
const unnamed = (data) => {
  const part = 'Content-Disposition: form-data; name='
  const type = 'Content-Type: application/octet-stream'
  return {
    method: 'POST',
    headers: { 'content-type': 'multipart/form-data; boundary=x' },
    body: `--x\r\n${part}"title"\r\n\r\nb\r\n--x\r\n${part}"files"; filename=""\r\n${type}\r\n\r\n${data}\r\n--x--\r\n`,
  }
}
// Node 20.3 and older versions of Deno 2 read some files without a name as text.
const isText = async (data) =>
  typeof (await new Response(unnamed(data).body, unnamed(data)).formData()).get('files') ===
  'string'
const sendUnnamed = async (data) => (await fetch(`${server.url}/files`, unnamed(data))).json()
const emptyIssue = (await isText('')) ? 'must be a file' : 'is required'
assert.equal((await sendUnnamed('')).issues[0].message, emptyIssue)
if (!(await isText('GIF89a'))) {
  assert.deepEqual(await sendUnnamed('GIF89a'), [['b', 'blob', 6, 'image/gif']])
}
assert.equal((await upload([new File(['<script>'], 'a.png', { type: 'image/png' })])).status, 422)
const me = (token) => api['GET /in/me']({ headers: { authorization: `Bearer ${token}` } })
assert.deepEqual([(await me('good')).data, (await me('bad')).status], ['me', 401])
if (globalThis.Bun) {
  const readQuiet = async () => {
    const got = []
    for await (const n of (await api['GET /quiet']()).data) got.push(n)
    return got
  }
  const [quiet, slow] = await Promise.all([readQuiet(), api['GET /slow']()])
  assert.deepEqual([quiet, slow.data], [[1, 2], 'done'])
}
const endless = (await fetch(`${server.url}/endless`)).body.getReader()
await endless.read()
await server.close()
assert.equal(total, 2)
assert.equal(stopped, 1)
const { Bun, Deno } = globalThis
console.log(Bun?.version ?? Deno?.version.deno ?? process.version)
// The endless route still sleeps.
;(globalThis.process ?? Deno).exit(0)
