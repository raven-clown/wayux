# Wayu

[![CI](https://github.com/raven-clown/wayux/actions/workflows/ci.yml/badge.svg)](https://github.com/raven-clown/wayux/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/wayux)](https://www.npmjs.com/package/wayux)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/raven-clown/wayux/badge)](https://scorecard.dev/viewer/?uri=github.com/raven-clown/wayux)
[![CodeQL](https://github.com/raven-clown/wayux/actions/workflows/codeql.yml/badge.svg)](https://github.com/raven-clown/wayux/actions/workflows/codeql.yml)

A TypeScript backend framework where every route stands on its own. Write one codebase, then run it as a monolith, a modular monolith or microservices.

```sh
npm i wayux
```

```ts
import { createApp, middleware, route, serve, t } from 'wayux'

const auth = middleware({ errors: { unauthorized: 401 } }, (c) => {
  if (c.header('authorization') !== 'Bearer demo') throw c.fail('unauthorized')
  return { user: { id: 1 } } // typed as c.user from here on
})

const getUser = route.with(auth).get(
  '/users/:id',
  {
    params: { id: t.int() },
    returns: { id: t.int(), name: t.string() }, // other fields are removed
    errors: { not_found: 404 },
  },
  (c) => {
    if (c.params.id > 100) throw c.fail('not_found')
    return { id: c.params.id, name: 'Mali' }
  },
)

export const app = createApp({ routes: [getUser] })
await serve(app, { port: 3000 })
```

```ts
import { createClient } from 'wayux/client'
import type { app } from './server.ts'

const headers = { authorization: 'Bearer demo' }
const api = createClient<typeof app>('http://localhost:3000', { headers })
const { data, error } = await api['GET /users/:id']({ params: { id: 7 } })

if (error) console.log(error.code) // 'not_found' | 'unauthorized' | 'invalid_request' | ...
else console.log(data.name) // string
```

> **Status: 0.2, experimental.** Nobody has run it in production yet.

| Runs on | Works with |
|---|---|
| Node 20.3 to 26, Bun 1.1 to 1.5, Deno 2, Cloudflare Workers | TypeScript 5.0 to 7.1, Zod 3.24 and 4, Valibot 1, ArkType 2 and 3 |

All of these are tested. See [docs/VERSIONS.md](docs/VERSIONS.md).

## New in 0.2

Events on [Kafka](docs/EVENTS.md#kafka), less work per request, and helpers for what most APIs need. If you come from 0.1, read "Upgrade" in the [changelog](CHANGELOG.md).

```ts
// The reply is a 201, and the OpenAPI document says so.
route.post('/users', { status: 201, body: NewUser, returns: User }, (c) => create(c.body))

// A relative path works on every runtime. The default status is 302.
route.get('/old', () => redirect('/new', 301))

// Cookies are checked like the query. New ones are HttpOnly, Secure and SameSite=Lax.
route.get('/me', { cookies: { session: t.optional(t.string()) } }, (c) => {
  if (!c.cookies.session) c.cookie('session', newId(), { maxAge: 3600 })
  return { known: c.cookies.session !== undefined }
})

// The first bytes decide the type. The client sends { file: Blob } as a form by itself.
const avatar = { file: t.file({ max: 1_000_000, types: ['png', 'jpeg'] }) }
route.post('/avatar', { bodyLimit: 1_100_000, body: avatar }, (c) => save(c.body.file))

// No token, a wrong one or no user is a 401. The type of c.user comes from what you return.
const auth = bearer(async (token) => ({ user: await findUser(token) }))

// Every route here runs auth. One made without `r` stops the app from starting.
group('/api', [auth], (r) => [r.get('/me', (c) => c.user), r.get('/orders', listOrders)])
```

A file is in memory as a whole. Send large ones straight to storage with a signed URL.

## What is different

- **No hidden scopes.** Middleware runs top to bottom and applies where you list it. There is no plugin encapsulation to learn.
- **Errors are typed** from the route to the client, and appear in the OpenAPI document.
- **Types stay fast.** Routes do not build on each other, so the cost grows in a straight line.
- **Safe by default.** Undeclared fields never leave the server, bodies are limited to 1 MB, and unexpected errors show the client only a plain 500.
- **No dependencies and no `eval`.** The same code runs on Cloudflare Workers.
- **Bring your own schemas.** Zod, Valibot and ArkType work anywhere `t` does.

## One codebase, four layouts

| Layout | What you do |
|---|---|
| Monolith | `createApp({ routes })` |
| Modular monolith | Split into `defineModule(name, { routes, consumers, start, stop, ready })` |
| Microservices | Deploy the same image several times with a different `MODULES` |
| Event-driven | `event()`, `on()` and `bus.publish()`, in memory, on Redis Streams or on Kafka |

```ts
// Runs everything, or only the modules named in MODULES.
const app = createApp({ modules: select([orders, billing], process.env.MODULES), bus })

// Calls billing inside the process, or over HTTP once BILLING_URL is set. The calling code never changes.
const billing = connect(billingModule, process.env.BILLING_URL, { timeout: 2_000, retries: 2 })
```

```ts
const OrderPaid = event('order.paid', { id: t.string() }, { key: 'id' })
const bus = createBus(redisBroker(new Redis(url)))      // or memoryBroker(), or kafkaBroker('localhost:9092')

on(OrderPaid, { retries: 5 }, async (order, info) => console.log(order.id, info.attempt))
await bus.publish(OrderPaid, { id: '42' })
```

Every module gets its own copy of an event, and replicas of a module share the work. Failed events are retried, then kept as dead letters in `<event>.dead.<consumer>`.

| | Memory | Redis | Kafka |
|---|---|---|---|
| Waiting events survive a restart | No | Yes | Yes |
| Events with the same `key` stay in order | No | No | Yes |
| Stops an event that kills the process again and again | No | Yes | No |
| Drops an event that nobody has read | When the process ends | After 1,000,000 newer ones, or your `maxLength` | After the retention time of the topic |

[docs/EVENTS.md](docs/EVENTS.md) has the details, how to set up Kafka, and how to write your own broker.

An event travels as JSON and is checked again when it arrives, so its schema has to accept its own result. `z.coerce.date()` works, and `publish` refuses data that the consumer could not read. A transform runs on both sides, so it must leave its own result as it is.

Delivery is **at least once**, so a handler can run twice. Use `info.id` to skip work already done. Saving to a database and publishing are two steps: if you cannot lose an event between them, use an outbox table. Wayu does not include one yet.

The full example is in [`examples/shop`](examples/shop).

## Kubernetes

`serve(app, { port: 3000, admin: 9090 })` opens a second, private port:

| Path | Use |
|---|---|
| `/livez` | Liveness. Never checks other systems, so a slow database cannot restart your pods |
| `/readyz` | Readiness. Runs each module's `ready` and checks the broker. A check that takes longer than 2 seconds is not ready (`readyTimeout` of `defineModule`) |
| `/metrics` | Prometheus: request times by route pattern, events handled, memory |

On SIGTERM the app turns not ready, keeps serving for 5 seconds while load balancers catch up, finishes running requests and events, then exits with 0. A stream that is still open after `grace` (20 seconds) is cut. Trace context (W3C `traceparent`) follows calls made with `from: c` and events. Manifests are in [`examples/shop/k8s`](examples/shop/k8s).

## Benchmarks

Thousands of requests per second, higher is better. Each number is the middle of 3 runs on 27 December 2026. We used Docker on a desktop computer (Core i7-14700). The server had one core, and `wrk` had another, with 64 connections. "GET" validates a path param and a query value. "POST" validates a JSON body. The frameworks also check the reply against a schema. Only NestJS does not, because it does not do that by itself.

| Node 26 | Text | GET | POST |
|---|--:|--:|--:|
| **Wayu 0.2** | **104** | 83 | 49 |
| Fastify 5.12 | 100 | **86** | **52** |
| Hono 5.0 + Zod | 95 | 38 | 35 |
| Elysia 2.0-rc.13 | 88 | 44 | 33 |
| Elysia 1.4 | 72 | 35 | 18 |
| NestJS 12.7 (Fastify) | 59 | 31 | 21 |
| Koa 3.3 + Zod | 47 | 35 | 27 |
| Express 5.3 + Zod | 35 | 32 | 24 |

| Bun 1.5 | Text | GET | POST |
|---|--:|--:|--:|
| **Wayu 0.2** | **239** | **160** | 91 |
| Elysia 2.0-rc.13 | 237 | 122 | **93** |
| Elysia 1.4 | 237 | 93 | 51 |
| Hono 5.0 + Zod | 237 | 101 | 83 |

Runs can differ by 10%, so read close numbers as a tie. On Node, that is Wayu and Fastify, although Fastify was 6% ahead in the POST. On Bun, it is all of Text, and Wayu and Elysia 2 in the POST. We tested Elysia 2 without its optional build plugin. In a real service, the database usually matters far more than any of this.

| Typed server and client | Type check, 300 routes | 1,000 routes | Memory, 1,000 routes | Bundle, gzip |
|---|--:|--:|--:|--:|
| **Wayu 0.1** | **1.5 s** | **5.3 s** | **277 MB** | **11 KB** |
| Elysia 1.4 | 2.2 s | 6.4 s | 688 MB | 89 KB |
| Elysia 2.0-rc.10 | 2.8 s | 9.1 s | 672 MB | 115 KB |
| Hono 5.0 + Zod | 4.7 s | 19.6 s | 1,459 MB | 35 KB |

This last table is older. It is from 20 December 2026, with TypeScript 5.9 on a 2-core cloud machine. The programs are in [`benchmarks`](benchmarks).

## When to choose something else

- **Fastify** for a large set of proven plugins, with about the same speed on Node.
- **NestJS** for dependency injection, or NATS, RabbitMQ and gRPC today.
- **Encore** if you want your cloud infrastructure created from code.
- **Hono or Elysia** if you need WebSockets, which Wayu does not have yet.

Also missing: rate limiting, sessions, an outbox, and brokers for NATS and RabbitMQ. [Help is welcome](CONTRIBUTING.md).

## What comes next

| Version | Contents |
|---|---|
| 0.3 | An outbox on PostgreSQL, so no event is lost |
| 0.4 | WebSockets, JWT, rate limits, then NATS and RabbitMQ |
| 0.5 | Website and Kubernetes tests in CI |

The tasks are in [PLAN.md](PLAN.md), and the release rules in [docs/VERSIONS.md](docs/VERSIONS.md).

## More

| Read | For |
|---|---|
| [examples/shop](examples/shop) | Two modules, run together or as two services |
| [From Express to Wayu](docs/from-express.md) | Move from Express to Wayu with one example |
| [benchmarks](benchmarks) | How the numbers above were made, and how to run them |
| [docs/EVENTS.md](docs/EVENTS.md) | Pick a broker, use Kafka, or write your own broker |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | How a request and an event move through the code |
| [CHANGELOG.md](CHANGELOG.md) | What changed in each version |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Your first pull request |
| [SUPPORT.md](SUPPORT.md) | Where to ask a question |
| [SECURITY.md](SECURITY.md) | How to report a security problem |
| [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) | How we treat each other |

## License

MIT
