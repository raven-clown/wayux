import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createClient } from '../src/client/client.ts'
import { createApp, group, middleware, route } from '../src/index.ts'
import { http } from './support/http.ts'

const auth = middleware({ errors: { unauthorized: 401 } }, (c) => {
  const user = c.header('x-user')
  if (!user) throw c.fail('unauthorized')
  return { user }
})
const as = (user: string) => ({ headers: { 'x-user': user } })

test('the middleware of a group runs before each of its routes', async () => {
  const log: string[] = []
  const first = middleware(() => void log.push('first'))
  const other = middleware({ use: [auth] }, (c) => ({ shout: c.user.toUpperCase() }))
  const app = createApp({
    routes: [
      group('/api', [first, auth], (r) => [
        r.get('/me', (c) => c.user),
        r.with(other).get('/loud', (c) => c.shout),
        r.post('/own', { use: [other] }, (c) => c.shout + c.user),
        group('/deep', [r.get('/a', (c) => c.user)]),
        group('/team', [first, auth, other], (inner) => [inner.get('/b', (c) => c.shout)]),
      ]),
      route.get('/open', () => 'open'),
    ],
  })
  const closed = ['GET /api/me', 'GET /api/loud', 'POST /api/own', 'GET /api/deep/a']
  for (const name of [...closed, 'GET /api/team/b']) {
    const [method, path] = name.split(' ') as [string, string]
    assert.equal((await http(app, path, { method })).status, 401, name)
  }
  log.length = 0
  assert.equal((await http(app, '/open')).status, 200)
  assert.deepEqual(log, [])

  const api = createClient(app)
  assert.equal((await api['GET /api/me'](as('mali'))).data, 'mali')
  assert.deepEqual(log, ['first'])
  assert.equal((await api['GET /api/loud'](as('mali'))).data, 'MALI')
  assert.equal((await api['POST /api/own'](as('mali'))).data, 'MALImali')
  assert.equal((await api['GET /api/deep/a'](as('mali'))).data, 'mali')
  assert.equal((await api['GET /api/team/b'](as('mali'))).data, 'MALI')
})

test('a route that does not run the middleware of its group stops the app from starting', () => {
  const sameCode = middleware({ errors: { unauthorized: 401 } }, auth.run)
  const viaOther = middleware({ use: [auth] }, () => {})
  const second = middleware(() => {})
  const plain = route.get('/plain', () => 1)
  for (const [name, start] of Object.entries({
    plain: () => group('/a', [auth], () => [plain]),
    nested: () => group('/a', [auth], (r) => [r.get('/ok', () => 1), group('/b', [plain])]),
    'nested with its own middleware': () =>
      group('/a', [auth], () => [group('/b', [second], (r) => [r.get('/plain', () => 1)])]),
    'only one of two': () =>
      group('/a', [auth, second], () => [route.with(auth).get('/plain', () => 1)]),
    'a copy of the middleware': () =>
      group('/a', [auth], () => [route.with(sameCode).get('/plain', () => 1)]),
    'through another middleware': () =>
      group('/a', [auth], () => [route.with(viaOther).get('/plain', () => 1)]),
  })) {
    assert.throws(
      start,
      /GET (\/b)?\/plain does not run the middleware of its group "\/a"\. Make it with the "r"/,
      name,
    )
  }
  // The same object is enough, wherever the route was made.
  assert.doesNotThrow(() =>
    group('/a', [auth], () => [route.with(second, auth).get('/x', () => 1)]),
  )
})
