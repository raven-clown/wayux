import assert from 'node:assert/strict'
import { test } from 'node:test'
import * as z from 'zod'
import { createClient } from '../src/client/client.ts'
import { createApp, route, serve, t } from '../src/index.ts'
import { http, json } from './support/http.ts'

const bytes = (...parts: (string | number[])[]) =>
  new Uint8Array(
    parts.flatMap((part) => [...(typeof part === 'string' ? Buffer.from(part) : part)]),
  )
const PNG = bytes([0x89], 'PNG\r\n', [0x1a], '\n', 'rest')
const SAMPLES = {
  png: PNG,
  jpeg: bytes([0xff, 0xd8, 0xff, 0xe0], 'rest'),
  webp: bytes('RIFF', [1, 2, 3, 4], 'WEBP', 'rest'),
  gif: bytes('GIF89a', 'rest'),
  pdf: bytes('%PDF-1.7', 'rest'),
}
type Kind = keyof typeof SAMPLES
const KINDS = Object.keys(SAMPLES) as Kind[]

const file = (data: Uint8Array | string, name = 'a.bin', type = '') =>
  new File([data as BlobPart], name, { type })
const form = (...fields: [string, string | File][]): RequestInit => {
  const body = new FormData()
  for (const [name, value] of fields) {
    if (typeof value === 'string') body.append(name, value)
    else body.append(name, value)
  }
  return { method: 'POST', body }
}
const issuesOf = async (response: Response) => ((await response.json()) as any).issues

test('the first bytes decide the type, whatever the client says', async () => {
  const app = createApp({
    routes: KINDS.map((kind) =>
      route.post(`/${kind}`, { body: { file: t.file({ types: [kind] }) } }, async (c) => ({
        name: c.body.file.name,
        type: c.body.file.type,
        text: Buffer.from(await c.body.file.arrayBuffer()).toString('latin1'),
      })),
    ),
  })
  for (const kind of KINDS) {
    for (const real of KINDS) {
      const upload = file(SAMPLES[real], `x.${kind}`, `image/${kind}`)
      const response = await http(app, `/${kind}`, form(['file', upload]))
      assert.equal(response.status, kind === real ? 200 : 422, `${real} sent as ${kind}`)
    }
  }
  const page = file('<script>alert(1)</script>', 'cat.png', 'image/png')
  const fake = await http(app, '/png', form(['file', page]))
  assert.deepEqual(await issuesOf(fake), [
    { in: 'body', path: ['file'], message: 'must be a png file' },
  ])
  const short = await http(app, '/webp', form(['file', file('RIFF')]))
  assert.equal(short.status, 422)
  // What a handler stores as the type must be what the bytes say.
  const honest = await http(app, '/png', form(['file', file(PNG, 'cat.html', 'text/html')]))
  assert.deepEqual(await honest.json(), {
    name: 'cat.html',
    type: 'image/png',
    text: Buffer.from(PNG).toString('latin1'),
  })
})

test('several files, text next to them, and a limit per file', async () => {
  const app = createApp({
    routes: [
      route.post(
        '/album',
        {
          body: {
            title: t.string(),
            year: t.int(),
            photos: t.array(t.file({ max: 20, types: ['png', 'gif'] }), { max: 2 }),
          },
        },
        ({ body }) => ({ ...body, photos: body.photos.map((photo) => photo.size) }),
      ),
    ],
  })
  const send = (...photos: File[]) =>
    http(
      app,
      '/album',
      form(['title', 'a'], ['year', '2026'], ...photos.map((p): [string, File] => ['photos', p])),
    )
  const one = file(PNG)
  assert.deepEqual(await (await send(one)).json(), { title: 'a', year: 2026, photos: [PNG.length] })
  assert.equal((await send(one, file(SAMPLES.gif))).status, 200)
  assert.deepEqual(
    (await issuesOf(await send(one, one, one)))[0].message,
    'must have at most 2 items',
  )
  assert.deepEqual(await issuesOf(await send(one, file(bytes([...PNG], '123456789')))), [
    { in: 'body', path: ['photos', 1], message: 'must be at most 20 bytes' },
  ])
  assert.deepEqual((await issuesOf(await send(one, file('text'))))[0], {
    in: 'body',
    path: ['photos', 1],
    message: 'must be a png or gif file',
  })
})

test('a file input that was left empty counts as missing', async () => {
  const app = createApp({
    routes: [
      route.post('/', { body: { a: t.optional(t.file({ types: ['png'] })) } }, (c) => ({
        got: c.body.a?.size ?? null,
      })),
      route.post('/must', { body: { a: t.file() } }, (c) => c.body.a.size),
      route.post('/name', { body: { a: t.file() } }, ({ body: { a } }) => [a.name, a.type]),
    ],
  })
  const head = 'Content-Disposition: form-data; name="a"; filename=""'
  const unnamed = (data: string): RequestInit => ({
    method: 'POST',
    headers: { 'content-type': 'multipart/form-data; boundary=X' },
    body: `--X\r\n${head}\r\nContent-Type: text/csv\r\n\r\n${data}\r\n--X--\r\n`,
  })
  const empty = unnamed('')
  // The name that a form gives to a blob. Without this, it depends on the runtime.
  assert.deepEqual(await (await http(app, '/name', unnamed('a'))).json(), ['blob', 'text/csv'])
  assert.deepEqual(await (await http(app, '/', empty)).json(), { got: null })
  assert.equal((await issuesOf(await http(app, '/must', empty)))[0].message, 'is required')
  // An empty file with a name was chosen on purpose.
  assert.equal(await (await http(app, '/must', form(['a', file('')]))).json(), 0)
  for (const wrong of [json({ a: 'x' }), form(['a', 'x'])]) {
    assert.equal((await issuesOf(await http(app, '/must', wrong)))[0].message, 'must be a file')
  }
})

test('bodyLimit on a route is used in place of the one of the app', async () => {
  const body = t.string()
  const app = createApp({
    bodyLimit: 20,
    routes: [
      route.post('/app', { body }, (c) => c.body.length),
      route.post('/more', { bodyLimit: 40, body }, (c) => c.body.length),
      route.post('/less', { bodyLimit: 10, body }, (c) => c.body.length),
    ],
  })
  const send = async (path: string, size: number) =>
    (await http(app, path, json('x'.repeat(size - 2)))).status
  assert.deepEqual([await send('/app', 20), await send('/app', 21)], [200, 413])
  assert.deepEqual([await send('/more', 40), await send('/more', 41)], [200, 413])
  assert.deepEqual([await send('/less', 10), await send('/less', 11)], [200, 413])
})

test('a list of another library takes one file, and still gets text as it was sent', async () => {
  const split = (value: unknown) => (typeof value === 'string' ? value.split(',') : value)
  const body = z.object({
    files: z.array(z.file()),
    tags: z.preprocess(split, z.array(z.string())),
  })
  const app = createApp({
    routes: [route.post('/', { body }, (c) => [c.body.files.length, c.body.tags])],
  })
  const one = await http(app, '/', form(['files', file('a')], ['tags', 'x,y']))
  assert.deepEqual(await one.json(), [1, ['x', 'y']])
  const two = form(['files', file('a')], ['files', file('b')], ['tags', 'x'], ['tags', 'y'])
  assert.deepEqual(await (await http(app, '/', two)).json(), [2, ['x', 'y']])
})

test('the app does not start with a limit that would let everything in', () => {
  for (const max of [Number.NaN, -1, '1mb' as any]) {
    assert.throws(() => t.file({ max }), /"max" of t\.file must be a number of bytes/)
  }
  const start = (app: object, own: object) => () =>
    createApp({ ...app, routes: [route.post('/x', { body: t.string(), ...own }, () => 1)] })
  for (const limit of [Number.NaN, -1, '1mb' as any]) {
    assert.throws(
      start({}, { bodyLimit: limit }),
      /POST \/x: "bodyLimit" must be a number of bytes/,
    )
    assert.throws(
      start({ bodyLimit: limit }, {}),
      /POST \/x: "bodyLimit" must be a number of bytes/,
    )
  }
  assert.doesNotThrow(start({}, { bodyLimit: Number.POSITIVE_INFINITY }))
  assert.doesNotThrow(start({}, { bodyLimit: 0 }))
})

test('the client sends a form when a field is a file', async () => {
  const app = createApp({
    routes: [
      route.post(
        '/post',
        {
          body: {
            title: t.string(),
            count: t.int(),
            draft: t.boolean(),
            at: t.string({ format: 'date-time' }),
            tags: t.array(t.string()),
            note: t.optional(t.string()),
            photo: t.optional(t.file({ types: ['png'] })),
            more: t.optional(t.array(t.file())),
          },
        },
        ({ body }) => ({ ...body, photo: body.photo?.name, more: body.more?.map((f) => f.name) }),
      ),
      route.post('/nested', { body: { a: t.unknown(), file: t.file() } }, () => 1),
    ],
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    for (const api of [createClient(app), createClient<typeof app>(server.url)]) {
      const at = '2026-12-28T00:00:00.000Z'
      const fields = { title: '\u0e2a', count: 2, draft: false, tags: ['a', 'b'] }
      const date = new Date(at) as unknown as string
      const plain = await api['POST /post']({ body: { ...fields, at: date, note: undefined } })
      assert.deepEqual(plain.data, { ...fields, at })
      const { data, error } = await api['POST /post']({
        body: { ...fields, at: date, note: undefined, photo: file(PNG, 'a.png'), more: [] },
      })
      assert.equal(error, null)
      assert.deepEqual(data, { ...fields, at, photo: 'a.png' })
      const several = await api['POST /post']({
        body: { ...fields, at, more: [file('1', 'x'), file('2', 'y')] },
      })
      assert.deepEqual(several.data?.more, ['x', 'y'])
      for (const a of [{ b: 1 }, null, [[1]]]) {
        const refused = await api['POST /nested']({ body: { a, file: file('x') } })
        assert.match(refused.error?.detail ?? '', /"a" does not fit in a form/)
      }
    }
  } finally {
    await server.close()
  }
})

test('openapi shows a form for a body with a file', () => {
  const app = createApp({
    routes: [
      route.post('/a', { body: { file: t.file({ max: 10 }), n: t.int() } }, () => 1),
      route.post('/b', { body: { files: t.optional(t.array(t.file())) } }, () => 1),
      route.post('/c', { body: { n: t.int() } }, () => 1),
      route.post('/zod', { body: z.object({ file: z.file() }) }, () => 1),
      route.post('/record', { body: t.record(t.file()) }, () => 1),
      route.post('/texts', { body: t.record(t.string()) }, () => 1),
    ],
  })
  const contentOf = (path: string) =>
    (app.openapi() as any).paths[path].post.requestBody.content as Record<string, any>
  assert.deepEqual(Object.keys(contentOf('/a')), ['multipart/form-data'])
  assert.deepEqual(contentOf('/a')['multipart/form-data'].schema.properties.file, {
    type: 'string',
    format: 'binary',
    maxLength: 10,
  })
  assert.deepEqual(Object.keys(contentOf('/b')), ['multipart/form-data'])
  assert.deepEqual(Object.keys(contentOf('/c')), ['application/json'])
  assert.deepEqual(Object.keys(contentOf('/zod')), ['multipart/form-data'])
  assert.deepEqual(Object.keys(contentOf('/record')), ['multipart/form-data'])
  assert.deepEqual(Object.keys(contentOf('/texts')), ['application/json'])
})
