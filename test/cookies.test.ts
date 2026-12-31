import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { Context } from '../src/index.ts'
import { createApp, middleware, redirect, route, serve, t } from '../src/index.ts'
import { http, quiet } from './support/http.ts'

/** Runs one handler and gives the `set-cookie` headers of its reply. */
async function cookiesOf(handler: (c: Pick<Context, 'cookie'>) => unknown): Promise<string[]> {
  const errors: unknown[] = []
  const app = createApp({
    routes: [route.get('/', (c) => void handler(c))],
    onError: (error) => void errors.push(error),
  })
  const response = await http(app, '/')
  if (errors[0]) throw errors[0]
  return response.headers.getSetCookie()
}

test('declared cookies are read, decoded and checked', async () => {
  const cookies = {
    id: t.string(),
    ids: t.optional(t.string()),
    count: t.optional(t.int(), 1),
    __proto: t.optional(t.string()),
  }
  const app = createApp({
    routes: [
      route.get('/', { cookies }, (c) => c.cookies),
      route.get('/plain', (c) => ({ cookies: c.cookies ?? null })),
    ],
  })
  const read = async (cookie: string) =>
    (await http(app, '/', { headers: { cookie } })).json() as Promise<any>
  assert.deepEqual(await read('id=a'), { id: 'a', count: 1 })
  // A name that starts the same, or ends the same, is another cookie.
  assert.deepEqual(await read('ids=b; xid=c; id=a; count=2'), { id: 'a', ids: 'b', count: 2 })
  assert.equal((await read('ids=b; xid=c')).issues[0].message, 'is required')
  // The browser sends the cookie of the closest path first.
  assert.equal((await read('id=near; id=far')).id, 'near')
  assert.equal((await read('id=%E0%B8%AA%3B%20=')).id, '\u0e2a; =')
  assert.equal((await read('id=100%')).id, '100%')
  assert.equal((await read('id="quoted"')).id, 'quoted')
  assert.equal((await read(' ;id;; id = a ;')).id, 'a')
  assert.deepEqual(await read('__proto__=x; constructor=y; id=a'), { id: 'a', count: 1 })

  const wrong = await http(app, '/', { headers: { cookie: 'id=a; count=x' } })
  assert.equal(wrong.status, 422)
  assert.deepEqual(((await wrong.json()) as any).issues, [
    { in: 'cookies', path: ['count'], message: 'must be an integer' },
  ])
  const none = await http(app, '/')
  assert.equal(none.status, 422)
  const plain = await http(app, '/plain', { headers: { cookie: 'id=a' } })
  assert.deepEqual(await plain.json(), { cookies: null })
})

test('a cookie is safe unless you ask for something else', async () => {
  const set = await cookiesOf((c) => {
    c.cookie('a', '1')
    c.cookie('b', '\u0e2a; x="1"\r\n', { maxAge: 3600, sameSite: 'strict' })
    c.cookie('c', 'x', { path: '/admin', domain: 'example.com', httpOnly: false, secure: false })
    c.cookie('d', 'x', { sameSite: 'none', maxAge: 0 })
    c.cookie('e', 'x', { sameSite: 'none', partitioned: true })
  })
  assert.deepEqual(set, [
    'a=1; Path=/; HttpOnly; Secure; SameSite=Lax',
    'b=%E0%B8%AA%3B%20x%3D%221%22%0D%0A; Max-Age=3600; Path=/; HttpOnly; Secure; SameSite=Strict',
    'c=x; Domain=example.com; Path=/admin; SameSite=Lax',
    'd=x; Max-Age=0; Path=/; HttpOnly; Secure; SameSite=None',
    'e=x; Path=/; HttpOnly; Secure; Partitioned; SameSite=None',
  ])
})

test('null deletes a cookie, with the path and domain it was set with', async () => {
  const set = await cookiesOf((c) => {
    c.cookie('a', null)
    c.cookie('b', null, { path: '/admin', domain: 'example.com', maxAge: 60 })
    c.cookie('c', null, { sameSite: 'none', partitioned: true })
  })
  assert.deepEqual(set, [
    'a=; Max-Age=0; Path=/; HttpOnly; Secure; SameSite=Lax',
    'b=; Max-Age=0; Domain=example.com; Path=/admin; HttpOnly; Secure; SameSite=Lax',
    'c=; Max-Age=0; Path=/; HttpOnly; Secure; Partitioned; SameSite=None',
  ])
})

test('a cookie that a browser would refuse or misread throws', async () => {
  for (const name of ['', 'a b', 'a=b', 'a;b', 'a\n', '\u0e2a', '"a"', 'a,b']) {
    await assert.rejects(
      cookiesOf((c) => c.cookie(name, 'x')),
      /is not a valid cookie name/,
      name,
    )
  }
  for (const maxAge of [1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
    await assert.rejects(
      cookiesOf((c) => c.cookie('a', 'x', { maxAge })),
      /"maxAge" must be a whole number of seconds/,
    )
  }
  for (const options of [{ path: '/a; Domain=evil' }, { domain: 'a\r\nb' }, { path: '/\u0e2a' }]) {
    await assert.rejects(
      cookiesOf((c) => c.cookie('a', 'x', options)),
      /cannot be used in a cookie/,
    )
  }
  const refused: [string, object, RegExp][] = [
    ['a', { sameSite: 'none', secure: false }, /"sameSite: none" needs "secure"/],
    ['a', { partitioned: true, secure: false }, /"partitioned" needs "secure"/],
    ['a', { sameSite: 'Lax' }, /"sameSite" must be strict, lax or none/],
    ['__Secure-a', { secure: false }, /this name needs "secure"/],
    ['__Host-a', { secure: false }, /this name needs "secure"/],
    ['__Host-a', { domain: 'a.com' }, /this name needs the path "\/" and no domain/],
    ['__Host-a', { path: '/x' }, /this name needs the path "\/" and no domain/],
  ]
  for (const [name, options, message] of refused) {
    await assert.rejects(
      cookiesOf((c) => c.cookie(name, 'x', options)),
      message,
    )
  }
  // The name counts too, and each of these letters is 9 bytes once it is encoded.
  for (const value of ['x'.repeat(4096), '\u0e2a'.repeat(456)]) {
    await assert.rejects(
      cookiesOf((c) => c.cookie('a', value)),
      /Cookie "a": the name and the value are over 4096 bytes/,
    )
  }
  assert.equal((await cookiesOf((c) => c.cookie('a', 'x'.repeat(4095)))).length, 1)
  assert.deepEqual(await cookiesOf((c) => c.cookie('__Host-a', 'x')), [
    '__Host-a=x; Path=/; HttpOnly; Secure; SameSite=Lax',
  ])
})

test('cookies stay on every kind of reply', async () => {
  const visit = middleware((c) => c.cookie('visit', '1'))
  const app = createApp({
    ...quiet,
    use: [visit],
    routes: [
      route.get('/two', (c) => {
        c.set('set-cookie', 'raw=1')
        c.cookie('two', '2')
        return 'ok'
      }),
      route.get('/fail', { errors: { gone: 410 } }, (c) => {
        c.cookie('two', '2')
        throw c.fail('gone')
      }),
      route.get('/crash', () => {
        throw new Error('x')
      }),
      route.get('/away', () => redirect('/two')),
    ],
  })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  try {
    for (const [path, status, names] of [
      ['/two', 200, ['visit', 'raw', 'two']],
      ['/fail', 410, ['visit', 'two']],
      ['/crash', 500, ['visit']],
      ['/away', 302, ['visit']],
      ['/missing', 404, ['visit']],
    ] as const) {
      const init: RequestInit = { redirect: 'manual' }
      for (const reply of [await http(app, path), await fetch(server.url + path, init)]) {
        assert.equal(reply.status, status, path)
        const set = reply.headers.getSetCookie().map((cookie) => cookie.split('=')[0])
        assert.deepEqual(set, names, path)
      }
    }
  } finally {
    await server.close()
  }
})

test('a middleware cannot replace c.cookies or c.cookie', async () => {
  for (const name of ['cookies', 'cookie']) {
    const errors: any[] = []
    const old = middleware(() => ({ [name]: {} }))
    const app = createApp({
      routes: [route.with(old).get('/', () => 1)],
      onError: (error) => void errors.push(error),
    })
    assert.equal((await http(app, '/')).status, 500)
    assert.equal(errors[0].message, `A middleware may not replace "c.${name}"`)
  }
})

test('openapi lists the cookies of a route', () => {
  const cookies = { session: t.string(), theme: t.optional(t.oneOf('dark', 'light')) }
  const app = createApp({ routes: [route.get('/', { cookies }, () => 1)] })
  const { parameters, responses } = (app.openapi() as any).paths['/'].get
  assert.deepEqual(parameters, [
    { name: 'session', in: 'cookie', required: true, schema: { type: 'string' } },
    { name: 'theme', in: 'cookie', required: false, schema: { enum: ['dark', 'light'] } },
  ])
  assert.ok(responses[422])
})
