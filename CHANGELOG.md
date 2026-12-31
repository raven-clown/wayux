# Changelog

## Unreleased

### Fixed

- A 500 that replaces a reply at the last moment keeps the headers set with `c.set`, such as the id of `requestId()` and those of `cors()`. They were lost when an `after` hook failed or the runtime refused the reply, for example because of a status of 99. When a hook fails, the hooks that did not run yet now run for the 500 as well. `c.after` does nothing once the hooks began to run, so use `c.set` in `onError`. For a refused reply, `onError` gets the context of the request, with its `requestId`, and a header it sets there reaches the client.
- On Node, the body of `c.req` can be closed at any time, and the reply still goes out. A middleware can also look at `c.req` or clone it before the route reads a body of any size. If something else read the body first, reading `c.req` gives a clear error.
- When an `after` hook fails, the stream of the reply it replaces is closed.
- A reply with a status from 100 to 199 is now a 500, on every runtime. These are not final answers, so a client would wait for another one.

## 0.2.1

Five pull requests, each from somebody who had not worked on Wayu before. Thank you! Most apps need no change. Read "Upgrade" if a `ready` of yours can take longer than 2 seconds, or if a proxy shows `/docs` under another path.

### Added

- Choose where the reference page lives with `docs.path`. It also finds its document behind a proxy that adds a prefix.
- `requestId()` middleware keeps a usable incoming `x-request-id`, makes a new one otherwise, and puts it on every reply, errors and 404s included. Use the same one in the app's `use` and in `route.with(ids)`, and the handler reads it as `c.requestId`, typed as a `string`.
- Cookies can be partitioned for embedded pages: `c.cookie('chat', id, { sameSite: 'none', partitioned: true })`.
- `t.string` checks URLs and IP addresses with the formats `uri`, `ipv4` and `ipv6`. `uri` needs a scheme and does not make a URL safe to call.

### Fixed

- `/readyz` answers when a check hangs. A check that takes longer than 2 seconds is not ready, and the reply names it. Change the limit of a module with `defineModule('db', { ready, readyTimeout: 5_000 })`. While a check still runs, Wayu does not start it again until 10 times the limit has passed, so a slow database does not get more and more calls. Thanks to @sar-kaar, who wrote this in #118.

### Upgrade

- A `ready` that takes longer than 2 seconds now counts as not ready. Old: `/readyz` waited for it. New: raise the limit with `readyTimeout`, and give the calls inside `ready` a shorter timeout of their own. The `ready` of a broker you wrote has to answer within 2 seconds, and that limit is fixed.
- The page at `/docs` now looks for `openapi.json` next to itself. This only matters if a proxy shows the page under another path, such as `/help/docs`, and sends `/openapi.json` to the app on its own. Old: the browser asked for `/openapi.json`. New: it asks for `/help/openapi.json`, so let the proxy send that to the app too.

## 0.2.0

Events on Kafka, less work per request, and helpers for what most APIs need: reply statuses, redirects, cookies, file uploads and login by token. It has everything from the betas below. Most apps on 0.1 need no change. Read "Upgrade" if you wrote a broker, read events from other programs, use `bodyLimit` or file forms, or have a middleware that returns `cookies` or `cookie`.

### Added

- When a process that reads from Kafka starts or stops, only the partitions that move stand still, for about a second. The one that had them first finishes what is running, for 15 seconds at most. After a crash, the others take over after about 30 seconds. Some events can still run twice. We killed processes while 10,000 events were on their way, 5 times in a row, and no event was lost.
- [docs/EVENTS.md](https://github.com/raven-clown/wayux/blob/main/docs/EVENTS.md) compares the brokers, shows how to set up Kafka, and how to write your own broker.

### Changed

- Events on Redis are faster. One process handles about twice as many quick events per second, and publishing is a little faster too. Events that are done share one `XACK`, and the next ones do not wait for it.

### Upgrade

- If your client code finds a network error by its missing headers, it no longer does. Old: `if (!result.headers)`. New: `if (result.error?.code === 'network')`.
- A date that does not exist, such as February 30, now gives a 422 with the `date` and `date-time` formats. In a reply with `returns` it gives a 500. Old: `t.string({ format: 'date' })` let it pass. New: correct the date, or use `t.string()`.
- Only for `wayux/kafka` from 0.2.0-beta.5: stop all old processes before you start new ones. Kafka does not let both read the same events, so a new process fails at startup while an old one runs. Nothing is lost, and the new ones go on where the old ones stopped.

### Fixed

- On Redis, an event no longer runs again only because its `XACK` failed. The `XACK` is sent again.

## 0.2.0-beta.5

Events on Kafka. Try it with `npm i wayux@next @platformatic/kafka`. Apps on beta.4 need no change, and all but `wayux/kafka` still runs on Node 20. To keep events in order, name their key: `event('order.paid', { id: t.string() }, { key: 'id' })`. For now, more events than usual repeat when processes start or stop, and after a crash the others can wait up to a minute.

### Added

- Events on Kafka: `npm i @platformatic/kafka`, then `import { kafkaBroker } from 'wayux/kafka'` and `createBus(kafkaBroker('localhost:9092'))`. It needs Node 22.22 or newer, or Bun. Events with the same `key` are handled one by one, in order, while events with other keys go on. An event that never ends stops its partition after 1,000 more, so put a time limit on calls to other systems. As with every broker, an event can arrive more than once.
  On Bun, it needs 1.3 or newer.
- `kafkaBroker` does not create topics by itself. At startup it names all that are missing, with the commands that create them. Set `createTopics: true` for development.
  Startup checks the topics that the app reads. One that it only publishes to is checked at the first `publish`.

## 0.2.0-beta.4

To prepare for Kafka, brokers now get the id and key of each event. Try it with `npm i wayux@next`. Most apps need no change. Read "Upgrade" if you wrote a broker, call `broker.publish`, set an event `id`, or read events from other programs.

### Added

- An event can name the field that keeps it in order: `event('order.paid', { id: t.string() }, { key: 'id' })`. The field must always hold text or a number, and `publish` refuses empty text. The message carries the value as `partitionkey`. It is for Kafka. Memory and Redis do not keep the order.
- `bus.publish(event, data, { tx })` gives an open database transaction to a broker that can save the event in it. The memory and Redis brokers throw, because they send at once.
- A broker can have a `start(topics)`. The app calls it before it subscribes, with every topic it reads and their dead letter topics.
- `onError` also gets the reason when the broker cannot store a dead letter.

### Upgrade

- If you wrote a broker, `publish` now gets a third argument: the event `id`, and `key` and `tx` if set. Old: `publish(topic, message)`. New: `publish(topic, message, options)`. TypeScript does not report the old form, so look for it yourself. If your broker cannot use `tx`, it must throw. If it calls another broker, it must pass `options` on.
- If your broker already has a method called `start`, the app now calls it too. Old: `await broker.start()` before `await app.start()`. New: only `await app.start()`, or give your method another name.
- If you call `broker.publish`, such as to send a dead letter again, TypeScript now asks for the id. Old: `broker.publish(topic, message)`. New: `broker.publish(topic, message, { id: JSON.parse(message).id })`. If the message has a `partitionkey`, also pass it as `key`.
- An event from another program without a usable `id` now goes to the dead letters. An `id` is text that is not empty, or a whole number up to 9007199254740991. Send larger numbers as text, because JSON rounds them. Before, the handler got it, and could not tell a repeat from a new event. Old: `{ "data": { "order": "42" } }`. New: `{ "id": "a1", "data": { "order": "42" } }`, with a different `id` for each event. To send such a dead letter again, first add an `id` to the message.
- `info.id` is always text. Before, it was a number when another program sent a number. Old: `if (info.id === 42)`. New: `if (info.id === '42')`.
- `bus.publish` refuses an empty `id`. Old: `{ id: order.ref ?? '' }`. New: `{ id: order.ref || crypto.randomUUID() }`.

### Fixed

- A broker that wraps `memoryBroker()` no longer loses an event when it cannot store the dead letter. While the app runs, the event comes back after a wait, as on Redis.
- An event that Wayu cannot read gets its own id for `onError`. Before, each one had the id `unknown`.

## 0.2.0-beta.3

The parts most APIs need: reply statuses, redirects, cookies, file uploads and login by token. Try it with `npm i wayux@next`. Most apps need no change. Read "Upgrade" if your middleware returns `cookies` or `cookie`. Read it too if you set `bodyLimit` or read files from forms.

### Added

- `status` on a route sets the status of its reply: `route.post('/users', { status: 201 }, ...)`. The OpenAPI document shows it too. With 204 or 205 the reply is empty, unless the handler returns a `Response`.
- `redirect('/new')` in a handler or a middleware sends the caller to another path or URL. The status is 302, or the one you name: `redirect('/new', 301)`. Over the network, the typed client follows the redirect. When it calls the app inside the process, it gives a `bad_response` error with the status and the headers.
- `cookies` on a route reads cookies, checks them like the query and shows them in the OpenAPI document: `{ cookies: { session: t.optional(t.string()) } }`. A cookie that does not pass gives a 422.
- `c.cookie(name, value, options)` sets a cookie. A value of `null` deletes it. The defaults are safe: `Path=/`, `HttpOnly`, `Secure` and `SameSite=Lax`. Wayu encodes the value. It throws for a cookie that browsers refuse, such as `sameSite: 'none'` without `secure`, or more than 4096 bytes.
- `t.file({ max, types })` checks an uploaded file. `types` can be `png`, `jpeg`, `webp`, `gif` and `pdf`. With `types`, the first bytes of the file decide, and `file.type` in the handler is the real type. Without `types`, any type of file passes and `file.type` is what the client sent.
- The typed client sends a form when a top-level body field is a `Blob` or a list of them. Before, a file became `{}`. A form cannot carry an empty list, so the client leaves that field out.
- `bodyLimit` on a route replaces the limit of the app for that route. Wayu reads files into memory, so keep the limit small. Send large files to storage with a signed URL. Bun itself stops at 128 MB.
- `group('/api', [auth], (r) => [r.get('/me', ...)])` puts middleware on every route of a group, with its types. The app does not start when a route in the group does not have that middleware. So you cannot leave out auth by mistake.
- `bearer((token, c) => ...)` makes a middleware that reads the token from the `Authorization` header. Wayu adds what you return to the context, with types. Without a token, the reply is a 401. An empty value in the returned object also gives a 401, such as `{ user: undefined }`, `{ user: [] }`, `{ user: {} }` or `{ isAdmin: false }`. So return `{ user }`, and keep fields that may be empty inside the user. An object such as `{ error: 'expired' }` is not empty, so it counts as a login.

### Upgrade

- `cookies` and `cookie` now belong to the context, so a middleware cannot return them. Each request through that middleware gets a 500, and TypeScript often reports an error in the handler. Old: `middleware((c) => ({ cookies: read(c) }))`. New: `middleware((c) => ({ jar: read(c) }))`.
- The app does not start when `bodyLimit` is not a number. Before, it ran without a limit. Old: `bodyLimit: Number(process.env.LIMIT)`, which is `NaN` without the variable. New: `bodyLimit: Number(process.env.LIMIT ?? 1_000_000)`.
- A file input where nobody chose a file now counts as missing, and a list of files leaves it out. Old: `if (c.body.photo.size === 0)`. New: make `photo` optional in the schema, then `if (!c.body.photo)`. A required file gives a 422. Older versions of Deno 2 read the input as text, so there an optional file gives a 422 too. A file with content but no name is now called `blob`.

### Fixed

- A Zod or Valibot list of files also takes a single file from a form: `body: { files: z.array(z.file()) }`. It does not work yet for every body that is one whole `z.object` or `v.object`.
- An error with a less common status, such as 423, gets the standard title of that status, such as `Locked`. It used to get `Error`.
- The client gives `undefined` for every empty reply of a handler that returns nothing, as the types say. Before, it gave an empty string when the status was not 204.
- A 205 reply never has a body. Before, `app.fetch` failed with a 500 on Node when the handler returned a value. Bun sent the value.

## 0.2.0-beta.2

The fixes of 0.1.4 for `npm i wayux@next`. Please update if your middleware reads `c.path`. Most apps need no change. Look at your routes if you use `*`, or if a fixed route such as `/users/@me` stands next to `/users/:name`.

### Security

- `c.path` has one form for each path, also in `onRequest`. Letters, digits and signs such as `@` are never encoded. Spaces, text outside ASCII and signs such as `/`, `?` and `%` always are, in capitals: `%2F`.
- A `*` param with an encoded slash or backslash gives a 422. A `:param` still accepts both.
- An encoded path that belongs to a fixed route in its plain form gives a 404. With the routes `/users/@me` and `/users/:name`, a call for the name `@me` is such a path. It used to reach `/users/:name`. The plain path gives a 404 too when the fixed route is written encoded, such as `/users/%40me`.
- A path that servers can read in two ways gives a 400, such as one with a `..` segment that the client left in. On Node a `#` in the URL does too. Browsers and `fetch` only send one when the URL has a `%` that is not encoded, such as `/100%/a b`.
- Two routes that only differ in encoding, such as `/a@b` and `/a%40b`, count as the same route. The app does not start with both.

## 0.2.0-beta.1

Wayu does less work per request on Node and Bun. Try it with `npm i wayux@next`. Two things can change for you. If your client code finds a network error with `if (!result.headers)`, change it to `if (result.error?.code === 'network')`. A wrong date that used to pass a `date` or `date-time` format now gives a 422. In a reply with `returns` it gives a 500.

### Changed

- Client results always include a `Headers` instance (empty after a network error) instead of `Headers | null`.
- Routes with a query are faster on Node. A small GET handles 17% more requests per second on Node 26, and 10% more on Node 22.
- Plain text replies are faster on Bun: 14% more requests per second for a short reply. From Bun 1.2.3, Bun's own server also finds the paths without params.

### Fixed

- The `date` and `date-time` formats in `t.string` reject invalid dates, times and UTC offsets, such as February 30 or `25:00`. This also applies to replies with `returns` and to events.
- Bun: a request without a `Host` header keeps its path and query.

## 0.1.4

Please update if your middleware reads `c.path`. Most apps need no change. Look at your routes if you use `*`, or if a fixed route such as `/users/@me` stands next to `/users/:name`.

### Security

- `c.path` has one form for each path, also in `onRequest`. Letters, digits and signs such as `@` are never encoded. Spaces, text outside ASCII and signs such as `/`, `?` and `%` always are, in capitals: `%2F`.
- A `*` param with an encoded slash or backslash gives a 422. A `:param` still accepts both.
- An encoded path that belongs to a fixed route in its plain form gives a 404. With the routes `/users/@me` and `/users/:name`, a call for the name `@me` is such a path. It used to reach `/users/:name`. The plain path gives a 404 too when the fixed route is written encoded, such as `/users/%40me`.
- A path that servers can read in two ways gives a 400, such as one with a `..` segment that the client left in. On Node a `#` in the URL does too. Browsers and `fetch` only send one when the URL has a `%` that is not encoded, such as `/100%/a b`.
- Two routes that only differ in encoding, such as `/a@b` and `/a%40b`, count as the same route. The app does not start with both.
- Bun: a request without a `Host` header keeps its path and query.

## 0.1.3

Fixes from going through all of the code. Most apps need no change. Set a higher `grace` if you have requests or streams that run longer than 20 seconds, because closing the server now cuts them. If a `group` prefix has a param, TypeScript now checks it: send it as a string, and remove a `@ts-expect-error` you added for it.

### Fixed

- Closing the server ends when a client keeps a stream or a request open. After `grace` (20 seconds) the rest is cut, and modules and consumers stop. That is true for `close()` too. The app used to wait forever, or exit with 1 on SIGTERM without stopping them. On SIGTERM, modules get 3 more seconds to stop. Deno and Bun before 1.4 cannot cut a connection, so there the app only stops waiting.
- Bun: a handler or a stream may be quiet for 255 seconds, the most Bun allows. The connection used to drop after 10.
- Client types: a param in a `group` prefix, such as `group('/t/:tenant', ...)`, is part of `params`. The call without it compiled and always failed.
- Client: a header of one call replaces a shared header that is written in another letter case. Both were sent, joined by a comma.
- Client: a connection that breaks halfway through a good reply gives `network`, not `bad_response` with status 200.
- `toNodeHandler` answers with a 500 and an error in `onError` when a body parser in front of it already read the body. The request used to wait forever.
- Events: every retry gets the event as it was published, without the changes of the try before.
- `memoryBroker`: when two apps share it, stopping one no longer takes the events away from the other.
- `redisBroker`: a `takeover` below 2,000 that is an odd number works. No event was handled before.
- A field or a path param may be called `constructor` or `toString`. A body without the optional field was refused, and so was every path with such a param that is not in `params`.
- OpenAPI leaves out a `pattern` with flags such as `i`, because the document cannot say them. The server still checks it.
- A module called `bus` counts for readiness next to the real bus.
- `serve`: `url` works for an IPv6 `hostname`, and `close()` removes the signal listeners. A SIGTERM after that ends the process as it does without Wayu.

## 0.1.2

Fixes from going through all of the code. Please update: one request could stop a Node server on 0.1.0 and 0.1.1.

### Added

- A route can set `deprecated: true` to mark it as going away in the OpenAPI document. The route still works the same.

### Security

- Node: a request line that is not a URL, such as `GET http://[`, gets a 400. It used to stop the process.
- `t.number()` and `t.int()` refuse a long wrong value from a query or a form in one pass. A 200 KB value used to block the server for seconds.
- A reply that cannot be sent becomes a plain 500 and reaches `onError`: a header value with a line break or text outside Latin-1, a status such as 99, or a `Response` that was already used. On Node it used to stop the process or drop the connection.
- A check of a schema library that turns async because it throws gives an error reply. It used to stop the process.

### Fixed

- Client: a call with a signal that is already aborted returns a `network` error without calling the server, and leaves no unhandled rejection.
- Events: a retry no longer leaves a listener behind, and stopping no longer runs a retry that was waiting. Redis delivers it again later, `memoryBroker()` loses it.
- An error no longer keeps `etag`, `content-disposition` and other headers that described the answer that failed. On an unexpected error `cache-control` becomes `no-store`.
- A 422 lists at most 100 problems and cuts very long keys. A 1 MB body could get a 34 MB answer.
- Query lists work with Valibot and Zod 3 arrays, with Zod lists such as `z.array(z.coerce.date())`, and with `t.array()` inside `t.nullable()` and `t.union()`.
- `t.unknown()`, and `t.nullable()` or `t.union()` around `t.optional()`, may be missing, as their types say.
- Node: reading `c.req` with a Host header that is not a host gives a 400. It used to give a 500, or a URL with another path than the one that ran.
- Client: every retry of a PUT or DELETE sends the whole body.
- Client, in process: a timeout or an abort ends the stream of a generator route and the wait for any other body. That is a `network` error now, also over HTTP.
- Events: when a module cannot subscribe to everything, the consumers that did subscribe are stopped.
- `openapi()` keeps a route path such as `/__proto__` as a plain key, and turns every `*` in a path into `{rest}`.

### Changed

- Events: `publish` refuses data that its own schema could not read on arrival, such as the result of `z.date()`. It used to go to the dead letters.
- The GitHub release also has `<file>.sigstore.json`, a signed provenance that `gh attestation verify` checks.

## 0.1.1

The same code as 0.1.0. Only the way it is published changes.

### Changed

- CI builds and publishes the package on GitHub, so npm shows where the package came from (provenance).
- The GitHub release has the package file and its SHA-256 checksum.

## 0.1.0

The first release. On npm the package is `wayux`, because npm does not allow the name `wayu`. Import from `wayux`, `wayux/client`, `wayux/redis` and `wayux/node`.

### Added

- Routes with typed params, query, body, replies and errors. Undeclared fields never leave the server.
- Middleware that runs top to bottom, only where you list it, and adds typed values to `c`.
- A typed client: `createClient<typeof app>(url)` and `api['GET /users/:id'](...)`, with typed errors.
- Schemas with `t`, or with Zod, Valibot and ArkType through Standard Schema.
- An OpenAPI document with every declared error.
- Modules with `defineModule`, and `select` to run only the modules named in `MODULES`.
- `connect` to call a module in the same process, or over HTTP once its URL is set.
- Events with `event`, `on` and `bus.publish`, in memory or on Redis Streams. Delivery is at least once, with retries and dead letters.
- Runs on Node, Bun and Deno with `serve`, and on Cloudflare Workers by exporting the app.
- On Node, Bun and Deno: a private admin port with `/livez`, `/readyz` and Prometheus `/metrics`, and graceful shutdown on SIGTERM.
- W3C trace context across calls and events.
- CORS, a 1 MB body limit by default, and a plain 500 for unexpected errors.
- The client refuses a path param that is `.` or `..`, so `{ name: '..' }` cannot reach another route.
- The `/docs` page loads `@scalar/api-reference` 1.89.0 with an integrity hash. Wayu serves the page with a Content-Security-Policy. The page may only call its own origin and the `servers` in the docs options.
