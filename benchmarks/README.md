# Benchmarks

The programs behind the numbers in the [README](../README.md). Each framework does the same work: validate the input, check the reply against a schema, and remove undeclared fields.

## Time per request, no network

```sh
npm run build
node benchmarks/overhead.mjs
bun benchmarks/overhead.mjs
```

It prints microseconds per request for three paths:

| Column | What it times |
|---|---|
| core | `app.handle`: routing, validation, the handler and the reply |
| web | `app.fetch`, as Bun, Deno and Workers call it, without building the `Request`. It includes reading the reply body in JavaScript, which a real server does natively |
| node | the Node handler with stand-in `req` and `res`, as `node:http` calls it |

Lower is better. Use it before and after a change. It runs on any machine.

## The speed check in CI

A pull request that changes `src/` is timed against `main`, on Node and Bun. To do the same on your machine, build both and give the two `dist` folders:

```sh
node benchmarks/compare.mjs ../main/dist dist        # add bun to run it on Bun
```

It runs `overhead.mjs` 5 times for each build, in turns. A path is slower when both its fastest and its middle run take more than 5% and more than 0.05 microseconds longer. A slower path is measured again, and the check fails only when it is slower both times. It also fails when a build gives a wrong reply, because errors are quick to make and would look fast.

Why so careful: we timed the same code against itself, 40 pairs of runs on Bun and 16 on Node, on Windows. With only the fastest run and the 5% rule, more than half of the checks would fail. With these rules it is less than 1 in 100 when we draw many checks at random from those runs, and a GET that gets 0.25 microseconds slower was still found every time. The exception is `web` on Node. Node's own `Request` takes most of that time, so only a loss of about 1 microsecond shows.

The job summary also shows requests per second for both. Those numbers never fail the check, because the machines are shared.

Both builds run the `overhead.mjs` of the branch. A new case there can only use what `main` already has, so add the case in a second pull request when it needs a new API.

The check does not block a merge. If a fix has to cost some speed, say why in the pull request.

## Requests per second

Needs Linux or WSL with `wrk`, `taskset` and at least 2 CPU cores.

```sh
npm run build
bash benchmarks/setup.sh             # one folder per framework in benchmarks/.work
cd benchmarks/.work
bash run.sh node wayu fastify hono elysia1 elysia2
bash run.sh bun wayu elysia1 elysia2 hono
```

The server gets core 0 and `wrk` gets core 1, with 64 connections. On a processor with two threads per core, those two are often the same core. Then pick others: `APP_CORE=2 LOAD_CORE=4 bash run.sh ...`. `profile.sh` takes them too. `lscpu -e` shows which belong together. Each framework runs 3 times. Use the middle number. Runs can differ by 10%, so read close numbers as a tie.

## Events per second

```sh
npm run build
KAFKA_SERVERS=127.0.0.1:19092 node benchmarks/events.mjs kafka
REDIS_URL=redis://127.0.0.1:6379 node benchmarks/events.mjs redis
HOLD=100 REDIS_URL=redis://127.0.0.1:6379 node benchmarks/events.mjs redis
```

It sends 100,000 events of 1 KB with 100 keys, 500 at once, and then handles them. The other program is a small one on the same client library that gives the same guarantees: it waits for the broker on `publish`, and marks an event as done only after its handler. `HOLD` is the `concurrency` of the consumer on Redis, and the number of events the small program reads at once. The default is 10. Each run is a process of its own, and the middle one of three counts.

Thousands of events per second on 31 December 2026, with Node 26.15 in Docker on a Core i7-14700, Kafka 4.2.2 and Redis 8.12:

| | Wayu | Client alone | Difference |
|---|--:|--:|--:|
| Kafka, publish | 91 | 264 | -65% |
| Kafka, handle | 176 | 251 | -30% |
| Redis, publish | 62 | 116 | -46% |
| Redis, handle, 10 at once | 53 | 53 | 0% |
| Redis, handle, 100 at once | 164 | 193 | -15% |

Our goal is at most 20% behind. Publishing misses it on both, and so does handling on Kafka. The clients need only 4 to 9 microseconds for an event, and Wayu adds about 7 to publish one and 2 to handle it:

- `publish` checks the data, writes it as JSON, reads that back and checks it again. So an event that its consumer could not read never leaves. This is about half of the time.
- Each event gets an id, a time and a trace, in an envelope that other systems can read. That makes a message of 1 KB about 30% larger.
- A consumer checks the data again, because other programs can send events too.

The small program does none of this. A handler that asks a database one question takes far longer than all of it. On Windows and macOS, Docker makes the way to the broker slower, so the numbers are lower and closer together.

## Where the time goes

```sh
cd benchmarks/.work
bash ../profile.sh node wayu         # writes profiles/node-wayu.cpuprofile
bash ../profile.sh bun elysia1
```

Open the file in Chrome DevTools (Performance, load profile) or at speedscope.app.

## Type checking

```sh
cd benchmarks/.work
node gen.mjs 300
(cd wayu && npx tsc --extendedDiagnostics)
```

| File | Use |
|---|---|
| `wayu.mjs`, `fastify.mjs`, `hono.mjs`, `elysia1.mjs`, `elysia2.mjs`, `express.mjs`, `koa.mjs`, `nest.ts` | The same three routes in each framework |
| `post.lua` | The POST body for `wrk` |
| `overhead.mjs`, `compare.mjs` | Time per request, for one build or for two |
| `run.sh`, `table.mjs` | Requests per second, and a table of them: `bash run.sh node wayu fastify \| node ../table.mjs` |
| `events.mjs` | Events per second on Kafka and Redis |
| `gen.mjs` | Makes typed apps with many routes, for type check time |
