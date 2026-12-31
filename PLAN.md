# Plan

**Goal:** the first choice for people who want to start with a monolith and split it later without rewriting.

**In one line:** *Start as a monolith. Split without rewriting.*

Take the first open task, finish it in one commit, tick it, and repeat. Skip a task whose issue has an assignee: someone else is building it.

## Decided

| Topic | Decision | Reason |
|---|---|---|
| What we promise | One codebase, four layouts, and the fastest | Speed is the first thing people compare. Today Fastify wins GET and POST on Node, and Elysia wins Text on Bun, so the S tasks come first |
| Speed rivals | Fastify, Elysia and Hono, on Node and Bun | The fastest well-known servers. We do the same checks as they do |
| Easy before fast | Speed never makes the code users write longer or harder. Defaults are fast | People choose what they can learn in 10 minutes. Speed work stays inside Wayu |
| Main rivals | Encore and NestJS | Encore can split services too, but with its own tools. Wayu is only an npm package |
| Packages | One package with separate entry points, such as `wayux/kafka` | One person can look after it |
| Kafka client | `@platformatic/kafka`, with `@confluentinc/kafka-javascript` as plan B | Plain JavaScript, no compiler in Alpine images, still maintained |
| Brokers | Kafka in 0.2, NATS JetStream and RabbitMQ in 0.4. All pass the same tests | Changing the broker is one line, so each one has to behave the same or say where it does not |
| Order of events | The key belongs to the event: `event(name, data, { key: 'id' })` | A key given on each publish is easy to forget, and then the order breaks in silence |
| WebSockets | `crossws` as an optional peer | One API for all runtimes |
| Outbox | PostgreSQL only at first | One that works well is better than three |
| `Broker` change | Once, in M1-2, for both M1 and M2 | People with their own broker change it once |
| Languages | English in the repository | More people can help |
| Versions | Newest tools, oldest users. See [docs/VERSIONS.md](docs/VERSIONS.md) | |

**Not before 1.0:** ORM, dependency injection, decorators, GraphQL, gRPC, server-side rendering, code generators, cloud services.

## Tasks

### M0: ready to open, v0.1, 21 to 27 December 2026 ([details](plans/m0.md))
- [x] M0-1 Package details and community files
- [x] M0-2 Workers and Deno in CI
- [x] M0-3 Publishing workflow

### S: the fastest, v0.2, 28 December to 10 January ([details](plans/speed.md))
- [x] S-1 Measure where the time goes
- [x] S-2 A speed check in CI
- [x] S-3 Clean and write a reply in one pass: tried, not faster, so nothing changed
- [x] S-4 Node: fewer objects per request
- [x] S-5 Web runtimes: less work per request
- [x] S-6 Bun finds fixed paths itself
- [x] S-7 Run the benchmark again: Fastify is 6% ahead in the POST on Node, all else is within 5% or won

### D: easy to use, v0.2, 11 to 24 January ([details](plans/dx.md))
- [x] D-1 `status` for the success reply
- [x] D-2 `redirect`
- [x] D-3 Cookies
- [x] D-4 File uploads
- [x] D-5 `group` with middleware
- [x] D-6 Small things

### M1: Kafka, v0.2, 25 January to 14 February ([details](plans/m1.md))
- [x] M1-1 Try the Kafka client
- [x] M1-2 New `Broker` interface
- [x] M1-3 Track finished offsets
- [x] M1-4 Queues by key
- [x] M1-5 `kafkaBroker`
- [x] M1-6 Rebalance and shutdown
- [x] M1-7 Kill the consumers
- [x] M1-8 Speed of events: handling is close to the clients, publishing is about half as fast because of our checks
- [x] M1-9 Docs

### M2: no lost events, v0.3, 15 February to 7 March ([details](plans/m2.md))
- [ ] M2-1 `transaction` and tables
- [ ] M2-2 `outbox`
- [ ] M2-3 `once`
- [ ] M2-4 Cleanup and metrics
- [ ] M2-5 The shop example on PostgreSQL
- [ ] M2-6 100 times `kill -9`

### M3: the usual parts, v0.4, 8 to 28 March ([details](plans/m3.md))
- [ ] M3-1 Correct `c.ip`
- [ ] M3-2 WebSockets on the server
- [ ] M3-3 WebSockets in the client
- [ ] M3-5 `jwt`
- [ ] M3-6 `rateLimit`
- [ ] M3-7 Limit running requests

### N: NATS and RabbitMQ, v0.4, 29 March to 11 April ([details](plans/brokers.md))
- [ ] N-1 Try both clients
- [ ] N-2 `natsBroker`
- [ ] N-3 `rabbitBroker`
- [ ] N-4 Kill, measure, explain

### M4: ready for everyone, v0.5, 12 April to 2 May ([details](plans/m4.md))
- [ ] M4-1 Check the code in the docs
- [ ] M4-2 Website
- [ ] M4-3 Real Kubernetes in CI
- [ ] M4-4 New benchmarks, with Encore
- [ ] M4-5 Ten good first issues

Versions and betas are in [docs/VERSIONS.md](docs/VERSIONS.md).

## Notes

Date, task, what a later task needs to know.

**29 December 2026, M1-1.** Real runs of `@platformatic/kafka` 2.24 with Kafka 4.2.2, on Node 22.24 and Bun 1.5. Both gave the same answers:

1. One offset per partition without auto commit: yes, with `autocommit: false` and `consumer.commit()`.
2. Hear about a rebalance and wait: yes. The promise of `protocolsMetadata` holds back the new join, and a commit still works during it.
3. Stop reading while the workers are busy: yes. Without a reader, the client sends no more requests.
4. Stop one partition only: not with a stream, where one stuck partition stopped the others. Yes with `joinGroup()` and one `consumer.fetch()` loop per partition.
5. Bun: yes.
6. One request for messages of different topics: yes. But 100 `send` calls at once are 100 requests, so we collect them ourselves. One message that is too large fails the whole call.
7. List and create topics: yes. A second create of the same topic is an error.

Also: give the producer `compatibilityPartitioner`. The default one does not pick partitions as the Java client does.

**29 December 2026, M1-5.** `kafkaBroker` passes the contract on Kafka 3.8 and 4.2, on Node and Bun. What differs from the plan, and what M1-6 needs:

1. One `consumer.fetch()` loop per Kafka node, not per partition. The client has one fetch session per node, so two loops on one node break each other. A partition without room is left out of the request.
2. `compatibilityPartitioner` puts every event without a key in partition 0, so those get a random partition instead.
3. The group is `<consumer>:<topic>`. With one group for all topics, each new consumer would interrupt the others.
4. When Kafka refuses a request, partitions without the bad event may already have theirs. Sending one by one then repeats them.
5. Every topic has its own queue for publishing. In a shared one, a deleted topic held up all others for 19 seconds.
6. A partition that moves to another node is read by one loop at a time. With two, the second answer replaced events that had not run. `test/fetcher.test.ts` has a fake client for this.
7. Left for M1-6: each new join starts all partitions again, a handler that never ends holds up `stop`, and errors while reading are tried again without telling anyone. After a `SIGKILL`, a new process waited 57 seconds to join, because the session of the client lasts 60. The others stood still for part of it, because their metadata waits behind the join on the same connection. A stop during such a wait takes 5 seconds.

**31 December 2026, M1-6 to M1-9.** What a later broker task needs to know:

1. `cooperative-sticky` lets a process keep its partitions. The client removes the lost ones from `consumer.assignments` first, and then calls `protocolsMetadata` before it joins again. That is the place to finish work and commit.
2. A commit during a join is refused, and the client answers by joining once more. With steady traffic the group never came to rest, so `commits.ts` holds commits back until the join is over.
3. Other processes hear of a join with their next heartbeat. It is now 1 second, because a partition that moves stands still until then.
4. After a crash, the others take over within the session of 30 seconds.
5. `test/chaos/events.mjs` ran 5 times in a row on Kafka and on Redis, and no event was lost. On Kafka, up to 200 of 10,000 ran twice.
6. On Redis, one `XACK` per event held the place of the next event until Redis had answered. `brokers/acks.ts` sends them together, and NATS and RabbitMQ can use it too.
7. Publishing is far behind the clients, because of the checks. The numbers are in `benchmarks/README.md`. The largest single part is that `publish` reads its own JSON back.
