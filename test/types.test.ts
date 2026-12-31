// Checked by `tsc`. Every @ts-expect-error fails the build if the mistake is ever allowed.

import * as z from 'zod'
import { kafkaBroker } from '../src/brokers/kafka/kafka.ts'
import { createClient } from '../src/client/client.ts'
import {
  bearer,
  createApp,
  defineModule,
  event,
  group,
  middleware,
  redirect,
  requestId,
  route,
  t,
} from '../src/index.ts'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false
const same = <_T extends true>() => {}

const User = t.object({ id: t.int(), name: t.string(), nick: t.optional(t.string()) })
const auth = middleware({ errors: { unauthorized: 401 } }, (c) => {
  if (!c.header('authorization')) throw c.fail('unauthorized')
  // @ts-expect-error not declared
  c.fail('nope')
  return { user: { id: 1, role: 'admin' as 'admin' | 'member' } }
})
const admin = middleware({ use: [auth], errors: { forbidden: 403 } }, (c) => {
  same<Equal<typeof c.user.role, 'admin' | 'member'>>()
  if (c.user.role !== 'admin') throw c.fail('forbidden')
})
const sometimes = middleware((c) => (c.header('x') ? { trace: 'a' } : undefined))

const getUser = route.get(
  '/users/:id',
  {
    params: { id: t.int() },
    query: { full: t.optional(t.boolean(), false), tag: t.optional(t.array(t.string())) },
    returns: User,
    errors: { not_found: 404 },
  },
  (c) => {
    same<Equal<typeof c.params, { id: number }>>()
    same<Equal<typeof c.query, { full: boolean; tag?: string[] | undefined }>>()
    if (c.params.id > 9) throw c.fail('not_found')
    return { id: c.params.id, name: 'a' }
  },
)
const create = route
  .with(admin)
  .post('/users', { body: { name: t.string(), email: z.email() } }, async (c) => {
    same<Equal<typeof c.body, { name: string; email: string }>>()
    return { id: c.user.id, at: new Date() }
  })
const plain = route.with(sometimes).get('/plain/:a/*', (c) => {
  same<Equal<typeof c.params, { a: string; '*': string }>>()
  same<Equal<typeof c.trace, string | undefined>>()
  return c.params.a
})
const feed = route.get('/feed', async function* () {
  yield { n: 1 }
})

// @ts-expect-error wrong reply type
route.get('/x', { returns: User }, () => ({ id: 'one', name: 'a' }))
// @ts-expect-error ":uid" is not in the path
route.get('/x/:id', { params: { uid: t.int() } }, () => 1)
// @ts-expect-error an error status belongs in "errors"
route.get('/x', { status: 404 }, () => 1)
// @ts-expect-error a redirect is not a success
route.get('/x', { status: 302 }, () => 1)

const made = route.post('/made', { status: 201, body: User, returns: User }, (c) => {
  same<Equal<typeof c.status, number>>()
  return c.body
})
const removed = route.delete('/made', { status: 204 }, () => true)
const raw = route.get('/raw', { status: 204 }, () => new Response('x'))
const statuses = createClient(createApp({ routes: [made, removed, raw] }))
export async function status() {
  const a = await statuses['POST /made']({ body: { id: 1, name: 'a' } })
  if (!a.error) same<Equal<typeof a.data.id, number>>()
  const b = await statuses['DELETE /made']()
  if (!b.error) same<Equal<typeof b.data, undefined>>()
  const c = await statuses['GET /raw']()
  if (!c.error) same<Equal<typeof c.data, unknown>>()
}

route.get(
  '/me',
  { cookies: { session: t.optional(t.string()), visits: t.optional(t.int(), 0) } },
  (c) => {
    same<Equal<typeof c.cookies, { visits: number; session?: string | undefined }>>()
    c.cookie('session', 'a', { maxAge: 3600, sameSite: 'strict' })
    c.cookie('session', null)
    // @ts-expect-error a number is not text
    c.cookie('visits', 1)
    // @ts-expect-error not a SameSite value
    c.cookie('session', 'a', { sameSite: 'Lax' })
    // @ts-expect-error not declared
    return c.cookies.other
  },
)
const upload = route.post(
  '/upload',
  { bodyLimit: 2_000_000, body: { file: t.file({ max: 1_000_000, types: ['png', 'pdf'] }) } },
  (c) => {
    same<Equal<typeof c.body, { file: File }>>()
    return { size: c.body.file.size }
  },
)
export async function files() {
  const api = createClient(createApp({ routes: [upload] }))
  const { data } = await api['POST /upload']({ body: { file: new Blob(['x']) } })
  if (data) same<Equal<typeof data, { size: number }>>()
  // @ts-expect-error a string is not a file
  await api['POST /upload']({ body: { file: 'x' } })
}
// @ts-expect-error not a type it can check
export const drawing = () => t.file({ types: ['svg'] })
route.get('/no-cookies', (c) => same<Equal<typeof c.cookies, undefined>>())
// Helpers that make a middleware from any type have to compile.
const provide = <T extends object>(value: T) => middleware(() => value)
const named = <K extends string, V>(key: K, value: V) =>
  middleware(() => ({ [key]: value }) as Record<K, V>)
const login = <T extends object>(find: (token: string) => Promise<T | undefined>) =>
  bearer(async (token) => ({ user: await find(token) }))
route
  .with(
    provide({ db: 1 }),
    named('tenant', 'a'),
    login(async () => ({ id: 1 })),
  )
  .get('/helpers', (c) => {
    same<Equal<typeof c.db, number>>()
    same<Equal<typeof c.tenant, string>>()
    same<Equal<typeof c.user, { id: number }>>()
  })
const loose = middleware(() => ({ user: {} }) as any)
route.with(loose).get('/loose', (c) => c.user)

// @ts-expect-error 200 does not send anyone anywhere
export const nowhere = () => redirect('/x', 200)
const old = route.get('/old', { returns: User }, () => redirect('/new', 301))
const untyped = route.get('/untyped', { returns: User }, () => JSON.parse('{}'))
const inbox = route.get('/inbox', (c) => (c.header('x') ? { unread: 1 } : redirect('/login')))
const member = middleware((c) => (c.header('x') ? { member: 1 } : redirect('/login')))
route.with(member).get('/member', (c) => same<Equal<typeof c.member, number>>())
export async function moved() {
  const api = createClient(createApp({ routes: [old, inbox, untyped] }))
  const c = await api['GET /untyped']()
  if (!c.error) same<Equal<Extract<typeof c.data, undefined>, never>>()
  const a = await api['GET /old']()
  if (!a.error) same<Equal<typeof a.data, undefined>>()
  const b = await api['GET /inbox']()
  if (!b.error) same<Equal<typeof b.data, { unread: number } | undefined>>()
}

const byToken = bearer(async (token, c) => {
  same<Equal<typeof token, string>>()
  // @ts-expect-error not on the context of a middleware
  c.nope
  return token === c.path ? { account: { id: 1 } } : undefined
})
const found = bearer(async (token) => ({ row: token ? { id: 1 } : undefined }))
route.with(found).get('/found', (c) => same<Equal<typeof c.row, { id: number }>>())
const yesOrNo = bearer((token) => token === 'a')
const account = route.with(byToken).get('/account', (c) => {
  same<Equal<typeof c.account, { id: number }>>()
  return c.account
})
const checked = route.with(yesOrNo).get('/checked', () => 1)
const short = bearer((token) => ({ user: token === 'a' && { id: 1 } }))
route.with(short).get('/short', (c) => same<Equal<typeof c.user, { id: number }>>())
// @ts-expect-error text has no name to add it under
bearer((token) => (token === 'a' ? 'mali' : undefined))
export async function tokens() {
  const api = createClient(createApp({ routes: [account, checked] }))
  const a = await api['GET /account']()
  if (a.error?.code === 'unauthorized') return
  if (!a.error) same<Equal<typeof a.data, { id: number }>>()
  // @ts-expect-error not an error of this route
  if ((await api['GET /checked']()).error?.code === 'forbidden') return
}

const guarded = group('/g/:org', [admin, sometimes], (r) => [
  r.get('/me', (c) => {
    same<Equal<typeof c.user.role, 'admin' | 'member'>>()
    same<Equal<typeof c.trace, string | undefined>>()
    // @ts-expect-error no middleware adds this
    c.nope
    return c.user.id
  }),
  r.with(member).get('/both', (c) => ({ id: c.user.id, member: c.member })),
  group('/in', [r.post('/body', { body: { n: t.int() } }, (c) => c.body.n + c.user.id)]),
])
// @ts-expect-error a group with middleware needs a function that makes its routes
export const noBuilder = () => group('/g', [admin], [route.get('/x', () => 1)])
export async function groups() {
  const api = createClient(createApp({ routes: [guarded] }))
  const a = await api['GET /g/:org/me']({ params: { org: 'x' } })
  if (!a.error) same<Equal<typeof a.data, number>>()
  else if (a.error.code === 'forbidden' || a.error.code === 'unauthorized') return
  const b = await api['GET /g/:org/both']({ params: { org: 'x' } })
  if (!b.error) same<Equal<typeof b.data, { id: number; member: number }>>()
  await api['POST /g/:org/in/body']({ params: { org: 'x' }, body: { n: 1 } })
  // @ts-expect-error wrong type
  await api['POST /g/:org/in/body']({ params: { org: 'x' }, body: { n: 'x' } })
}

const item = route.get('/items/:id', { params: { id: t.int() } }, (c) => c.params.id)
const list = route.get('/items', () => [1])
const tenant = group('/t/:tenant', [item, group('/in/:area', [list])])
const Line = { order: t.string(), n: t.int(), shop: t.optional(t.string(), 'main') }
event('keyed', Line, { key: 'order' })
event('keyed', Line, { key: 'n' })
event('keyed', Line, { key: 'shop' })
event('keyed', Line, {})
event('keyed', t.object(Line), { key: 'order' })
event('keyed', z.object({ id: z.uuid(), kind: z.enum(['a', 'b']) }), { key: 'kind' })
event('keyed', z.looseObject({ id: z.string() }), { key: 'id' })
event('keyed', z.union([z.object({ id: z.string() }), z.object({ id: z.int(), a: z.string() })]), {
  key: 'id',
})
// @ts-expect-error not a field
event('keyed', Line, { key: 'nope' })
// @ts-expect-error may be missing after the check
event('keyed', { id: t.optional(t.string()) }, { key: 'id' })
// @ts-expect-error may be null
event('keyed', z.object({ id: z.string().nullable() }), { key: 'id' })
// @ts-expect-error may hold anything
event('keyed', z.object({ id: z.any() }), { key: 'id' })
// @ts-expect-error holds an object
event('keyed', { user: User }, { key: 'user' })
// @ts-expect-error not text or a number
event('keyed', { paid: t.boolean() }, { key: 'paid' })
// @ts-expect-error only one of the two kinds has it
event('keyed', z.union([z.object({ a: z.string() }), z.object({ b: z.string() })]), { key: 'a' })
// @ts-expect-error a record may not have this field
event('keyed', z.record(z.string(), z.string()), { key: 'id' })
// @ts-expect-error a list has no fields
event('keyed', z.array(z.string()), { key: 'length' })
// @ts-expect-error text has no fields
event('keyed', t.string(), { key: 'length' })

t.string({ format: 'uri' })
// @ts-expect-error not a format
t.string({ format: 'url' })

const app = createApp({ routes: [getUser, group('/v1', [create, plain]), feed, tenant] })
const api = createClient<typeof app>('http://x')

export async function paramsInAPrefix() {
  await api['GET /t/:tenant/items/:id']({ params: { tenant: 'acme', id: 7 } })
  await api['GET /t/:tenant/in/:area/items']({ params: { tenant: 'acme', area: 'eu' } })
  // @ts-expect-error the param of the prefix is missing
  await api['GET /t/:tenant/items/:id']({ params: { id: 7 } })
  // @ts-expect-error params are required
  await api['GET /t/:tenant/in/:area/items']()
  // @ts-expect-error wrong type
  await api['GET /t/:tenant/items/:id']({ params: { tenant: 'acme', id: 'x' } })
}

export async function client() {
  const a = await api['GET /users/:id']({ params: { id: 1 }, query: { tag: ['a'] } })
  if (a.error) {
    same<Equal<typeof a.headers, Headers>>()
    same<
      Equal<
        typeof a.error.code,
        'not_found' | 'invalid_request' | 'too_large' | 'internal' | 'network' | 'bad_response'
      >
    >()
  } else same<Equal<typeof a.data, { id: number; name: string; nick?: string | undefined }>>()
  const b = await api['POST /v1/users']({ body: { name: 'a', email: 'b' } })
  if (b.error) {
    if (b.error.code === 'forbidden' || b.error.code === 'unauthorized') return
  } else same<Equal<typeof b.data, { id: number; at: string }>>()
  const { data } = await api['GET /feed']()
  if (data) for await (const item of data) same<Equal<typeof item, { n: number }>>()
  // @ts-expect-error unknown path
  await api['GET /nope']()
  // @ts-expect-error params are required
  await api['GET /users/:id']()
  // @ts-expect-error wrong type
  await api['GET /users/:id']({ params: { id: 'x' } })
  // @ts-expect-error wrong method
  await api['POST /feed']()
}

export function kafkaOptions() {
  const login = { username: 'a', password: 'b' }
  kafkaBroker('a:9092,b:9092', { tls: true, sasl: { mechanism: 'SCRAM-SHA-512', ...login } })
  // @ts-expect-error a list of servers is one text, with commas
  kafkaBroker(['a:9092'])
  // @ts-expect-error unknown mechanism
  kafkaBroker('a:9092', { sasl: { mechanism: 'MD5', ...login } })
  // @ts-expect-error the password is required
  kafkaBroker('a:9092', { sasl: { mechanism: 'PLAIN', username: 'a' } })
}

export function moduleOptions() {
  defineModule('db', { ready: () => true, readyTimeout: 5_000 })
  // @ts-expect-error the time is a number of milliseconds
  defineModule('db', { ready: () => true, readyTimeout: '5s' })
}

export function docsOptions() {
  createApp({ docs: { title: 'Orders', version: '1', path: '/api/reference' } })
  // @ts-expect-error the docs path must be a string
  createApp({ docs: { title: 'Orders', version: '1', path: 42 } })
}

export function requestIdTypes() {
  const ids = requestId()
  const withId = route
    .with(ids)
    .get('/request-id', (c) => same<Equal<typeof c.requestId, string>>())
  createApp({ use: [ids], routes: [withId] })
  const correlationIds = requestId({ header: 'x-correlation-id' })
  route
    .with(correlationIds)
    .get('/correlation-id', (c) => same<Equal<typeof c.requestId, string>>())
  // @ts-expect-error the header name is text
  requestId({ header: 1 })
}
