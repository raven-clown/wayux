// Compiled against the published types with every supported TypeScript.
import {
  bearer,
  createApp,
  createBus,
  defineModule,
  event,
  group,
  memoryBroker,
  middleware,
  on,
  redirect,
  route,
  t,
} from 'wayux'
import { createClient } from 'wayux/client'
import { redisBroker } from 'wayux/redis'

const auth = middleware({ errors: { unauthorized: 401 } }, (c) => {
  if (!c.header('authorization')) throw c.fail('unauthorized')
  return { user: { id: 1 } }
})
const getUser = route
  .with(auth)
  .get(
    '/users/:id',
    { params: { id: t.int() }, returns: { id: t.int() }, errors: { not_found: 404 } },
    (c) => {
      if (c.params.id > c.user.id) throw c.fail('not_found')
      return { id: c.params.id }
    },
  )
const upload = route.post('/files', { body: { file: t.file({ types: ['png'] }) } }, (c) => {
  c.cookie('last', c.body.file.name, { maxAge: 60 })
  return c.body.file.size
})
const byToken = bearer((token) => (token ? { token } : undefined))
const mine = group('/mine', [byToken], (r) => [
  r.get('/token', { cookies: { seen: t.optional(t.int()) } }, (c) =>
    c.cookies.seen ? { token: c.token } : redirect('/', 303),
  ),
])
// @ts-expect-error the name belongs to Wayu
export const taken = middleware(() => ({ cookies: 1 }))
const Paid = event('paid', { id: t.string() })
const billing = defineModule('billing', {
  routes: [getUser, upload, mine],
  consumers: [on(Paid, (e) => e.id.length)],
})
const app = createApp({ modules: [billing], bus: createBus(memoryBroker()) })

export const broker = redisBroker
export async function read(): Promise<number | 'not_found' | 'other'> {
  const { data, error } = await createClient<typeof app>('http://x')['GET /users/:id']({
    params: { id: 1 },
  })
  if (error) return error.code === 'not_found' ? 'not_found' : 'other'
  return data.id
}
const api = createClient<typeof app>('http://x')
// @ts-expect-error the id must be a number
export const wrong = () => api['GET /users/:id']({ params: { id: 'a' } })
export const send = (file: Blob) => api['POST /files']({ body: { file } })
// @ts-expect-error a string is not a file
export const sendText = () => api['POST /files']({ body: { file: 'a' } })
export async function readToken(): Promise<string | undefined> {
  return (await api['GET /mine/token']()).data?.token
}
