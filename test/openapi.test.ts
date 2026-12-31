import assert from 'node:assert/strict'
import { test } from 'node:test'
import * as z from 'zod'
import { createApp, route, t } from '../src/index.ts'
import { http } from './support/http.ts'
import { createSample } from './support/sample-app.ts'

test('openapi', async () => {
  const doc = (await (await http(createSample().app, '/openapi.json')).json()) as any
  assert.equal(doc.openapi, '3.1.0')
  const op = doc.paths['/v1/users/{id}'].get
  assert.deepEqual(op.parameters, [
    { name: 'id', in: 'path', required: true, schema: { type: 'integer' } },
  ])
  assert.equal(op.responses[404].description, 'not_found')
  assert.deepEqual(op.responses[200].content['application/json'].schema.required, ['id'])
  const zod = createApp({
    routes: [route.post('/z', { body: z.object({ n: z.number() }) }, () => 1)],
  }).openapi() as any
  assert.equal(
    zod.paths['/z'].post.requestBody.content['application/json'].schema.properties.n.type,
    'number',
  )
})

test('openapi keeps odd paths as plain keys', () => {
  const doc = createApp({
    routes: [
      route.get('/__proto__', () => 1),
      route.post('/__proto__', () => 2),
      route.get('/files/*', () => 3),
    ],
  }).openapi() as any
  assert.deepEqual(Object.keys(doc.paths), ['/__proto__', '/files/{rest}'])
  assert.deepEqual(Object.keys(doc.paths['/__proto__']), ['get', 'post'])
  assert.equal(({} as any).get, undefined)
})

test('the docs page runs only the pinned reference script', async () => {
  const response = await http(createSample().app, '/docs')
  const page = await response.text()
  const [tag] = page.match(/<script src=[^>]+>/) ?? []
  assert.match(tag!, /@scalar\/api-reference@\d+\.\d+\.\d+\//)
  assert.match(tag!, /integrity="sha256-[A-Za-z0-9+/]+=*"/)
  assert.match(tag!, /crossorigin="anonymous"/)
  const src = /src="([^"]+)"/.exec(tag!)?.[1] ?? 'missing'
  const policy = response.headers.get('content-security-policy') ?? ''
  assert.match(policy, new RegExp(`script-src ${src.replaceAll('.', '\\.')};`))

  const servers = [{ url: 'https://api.example.com/v1' }, { url: '/relative' }]
  const app = createApp({ routes: [], docs: { title: 'T', version: '1', servers } })
  const withServers = (await http(app, '/docs')).headers.get('content-security-policy')
  assert.match(withServers!, /connect-src 'self' https:\/\/api\.example\.com;/)
})

test('a deprecated route is marked deprecated in openapi and still works', async () => {
  const app = createApp({
    routes: [
      route.get('/v1/users', { deprecated: true }, () => [{ id: 1 }]),
      route.get('/v2/users', {}, () => [{ id: 2 }]),
    ],
  })
  const doc = app.openapi() as any
  assert.equal(doc.paths['/v1/users'].get.deprecated, true)
  assert.equal('deprecated' in doc.paths['/v2/users'].get, false)
  const response = await http(app, '/v1/users')
  assert.equal(response.status, 200)
  assert.deepEqual(await response.json(), [{ id: 1 }])
})

test('openapi requires only the keys that must be there', () => {
  const body = {
    id: t.int(),
    any: t.unknown(),
    nick: t.nullable(t.optional(t.string())),
    size: t.union(t.optional(t.string()), t.int()),
  }
  const app = createApp({ routes: [route.post('/', { body }, () => 1)] })
  const { paths } = app.openapi() as any
  const { schema } = paths['/'].post.requestBody.content['application/json']
  assert.deepEqual(schema.required, ['id'])
})

test('openapi leaves out a pattern whose flags it cannot say', () => {
  const patternOf = (pattern: RegExp) => t.string({ pattern }).json.pattern
  assert.equal(patternOf(/^abc$/i), undefined)
  assert.equal(patternOf(/^a.c$/s), undefined)
  assert.equal(patternOf(/^abc$/), '^abc$')
  assert.equal(patternOf(/^abc$/dgu), '^abc$')
})

test('default docs use a relative URL for the OpenAPI document', async () => {
  const app = createApp({ routes: [], docs: { title: 'Orders', version: '1.0.0' } })
  const page = await http(app, '/docs')
  assert.equal(page.status, 200)
  assert.match(page.headers.get('content-type') ?? '', /text\/html/)
  const dataUrl = /data-url="([^"]+)"/.exec(await page.text())?.[1]
  assert.equal(dataUrl, 'openapi.json')
  assert.equal(new URL(dataUrl!, 'http://example.test/proxy/docs').pathname, '/proxy/openapi.json')
  const spec = await http(app, '/openapi.json')
  assert.equal(spec.status, 200)
  assert.equal(((await spec.json()) as { openapi: string }).openapi, '3.1.0')
})

test('custom docs serve the reference and a relative OpenAPI document', async () => {
  const docs = { title: 'Orders', version: '1.0.0', path: '/api/reference' }
  const app = createApp({ routes: [], docs })
  const page = await http(app, '/api/reference')
  assert.equal(page.status, 200)
  const dataUrl = /data-url="([^"]+)"/.exec(await page.text())?.[1]
  assert.equal(dataUrl, 'reference/openapi.json')
  assert.equal(
    new URL(dataUrl!, 'http://example.test/proxy/api/reference').pathname,
    '/proxy/api/reference/openapi.json',
  )
  const spec = await http(app, '/api/reference/openapi.json')
  assert.equal(spec.status, 200)
  assert.equal(((await spec.json()) as { openapi: string }).openapi, '3.1.0')
  assert.equal((await http(app, '/docs')).status, 404)
  assert.equal((await http(app, '/openapi.json')).status, 404)
})

test('docs routes cannot duplicate application routes', () => {
  const docs = { title: 'Orders', version: '1.0.0', path: '/api/reference' }
  for (const path of ['/api/reference', '/api/reference/openapi.json'] as const) {
    assert.throws(
      () => createApp({ routes: [route.get(path, () => 'existing')], docs }),
      /defined twice/,
    )
  }
})

test('docs configuration stays out of OpenAPI metadata and preserves CSP', async () => {
  const app = createApp({
    routes: [],
    docs: {
      title: 'Orders',
      version: '1.0.0',
      description: 'Order API',
      path: '/api/reference',
      servers: [{ url: 'https://api.example.com' }],
    },
  })
  const spec = (await (await http(app, '/api/reference/openapi.json')).json()) as {
    info: Record<string, unknown>
    servers: unknown
  }
  assert.deepEqual(spec.info, { title: 'Orders', version: '1.0.0', description: 'Order API' })
  assert.deepEqual(spec.servers, [{ url: 'https://api.example.com' }])
  assert.deepEqual(app.openapi().info, spec.info)
  const response = await http(app, '/api/reference')
  const policy = response.headers.get('content-security-policy') ?? ''
  assert.match(policy, /script-src https:\/\/cdn\.jsdelivr\.net\//)
  assert.match(policy, /connect-src 'self' https:\/\/api\.example\.com;/)
  assert.match(policy, /base-uri 'none'/)
  assert.match(await response.text(), /integrity="sha256-[A-Za-z0-9+/]+=*"/)
})

test('openapi preserves supplied info fields without including docs options', async () => {
  const docs = {
    title: 'Orders',
    version: '1.0.0',
    contact: { name: 'API support', email: 'support@example.com' },
    license: { name: 'MIT' },
    path: '/api/reference',
    servers: [{ url: 'https://api.example.com' }],
  }
  const app = createApp({ docs })
  const spec = (await (await http(app, '/api/reference/openapi.json')).json()) as {
    info: Record<string, unknown>
    servers: unknown
  }
  assert.deepEqual(spec.info, {
    title: docs.title,
    version: docs.version,
    contact: docs.contact,
    license: docs.license,
  })
  assert.deepEqual(spec.servers, docs.servers)
  assert.deepEqual(app.openapi().info, spec.info)
  assert.deepEqual(app.openapi(docs).info, spec.info)
})

test('a docs path ending in a slash resolves its document behind a proxy', async () => {
  const app = createApp({
    routes: [],
    docs: { title: 'Orders', version: '1', path: '/api/reference/' },
  })
  const page = await http(app, '/api/reference/')
  assert.equal(page.status, 200)
  const dataUrl = /data-url="([^"]+)"/.exec(await page.text())?.[1]
  assert.equal(dataUrl, 'openapi.json')
  assert.equal(
    new URL(dataUrl!, 'http://example.test/proxy/api/reference/').pathname,
    '/proxy/api/reference/openapi.json',
  )
  assert.equal((await http(app, '/api/reference/openapi.json')).status, 200)
})

test('docs paths must be fixed local URL paths', () => {
  for (const path of [
    'relative',
    '//example.com',
    '/a//b',
    '/a/./b',
    '/a/../b',
    '/:id',
    '/a?b',
    '/a#b',
    '/a b',
    '/a\u0001b',
    '/a%2',
    '/api/{version}',
    '/api/caf\u00e9',
    '/api/`name',
    '/api/^name',
    '/api/%2e',
    '/api/%2e%2E',
    '/api/.%2e',
    '/api/%2e.',
  ]) {
    assert.throws(
      () => createApp({ routes: [], docs: { title: 'Orders', version: '1', path } }),
      (error: Error) => error.message.startsWith(`docs.path "${path}" cannot be served.`),
    )
  }
})

test('docs paths accept percent-encoded non-ASCII characters', async () => {
  const app = createApp({ docs: { title: 'Orders', version: '1', path: '/a%C3%A9' } })
  const page = await http(app, '/a%C3%A9')
  assert.equal(page.status, 200)
  assert.match(await page.text(), /data-url="a%C3%A9\/openapi.json"/)
  assert.equal((await http(app, '/a%C3%A9/openapi.json')).status, 200)
})

test('docs paths with replacement characters retain their relative document URL', async () => {
  const app = createApp({ docs: { title: 'Orders', version: '1', path: '/api/$&' } })
  const page = await http(app, '/api/$&')
  assert.equal(page.status, 200)
  const dataUrl = /data-url="([^"]+)"/.exec(await page.text())?.[1]
  assert.equal(dataUrl, '$&amp;/openapi.json')
  assert.equal(
    new URL(dataUrl!.replaceAll('&amp;', '&'), 'http://example.test/proxy/api/$&').pathname,
    '/proxy/api/$&/openapi.json',
  )
  assert.equal((await http(app, '/api/$&/openapi.json')).status, 200)
})
