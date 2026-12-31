# Events

How to pick a broker, run events on Kafka, and write a broker of your own. The first steps are in the [README](../README.md#one-codebase-four-layouts).

## Which broker

The code of your modules is the same on all three. Only the line with `createBus` changes.

| | `memoryBroker()` | `redisBroker(redis)` | `kafkaBroker(servers)` |
|---|---|---|---|
| Use it for | Development, tests, one process | Most apps | Events in order, many events, other programs that read them |
| Needs | Nothing | Redis 6.2 and `ioredis` | Kafka 3.8, Node 22.22 or Bun 1.3, and `@platformatic/kafka` |
| Waiting events survive a restart | No | Yes, as far as your Redis saves to disk | Yes |
| Events with the same key stay in order | No | No | Yes |
| An event that kills the process | Is lost with the process | Goes to the dead letters after `retries` more tries | Comes back after each restart, until you fix the handler |
| Drops an event that nobody has read | When the process ends | When the stream holds more than `maxLength` entries, 1,000,000 by default | After the retention time of the topic, 7 days by default in Kafka |
| Processes that can share one consumer | One | Any number | As many as the topic has partitions |

All of them deliver **at least once**. A handler can see the same event twice, so use `info.id` to skip work that is done.

## Kafka

```sh
npm i wayux @platformatic/kafka
```

```ts
import { createApp, createBus, defineModule, event, on, serve, t } from 'wayux'
import { kafkaBroker } from 'wayux/kafka'

const OrderPaid = event('order.paid', { id: t.string() }, { key: 'id' })

const bus = createBus(kafkaBroker('kafka-1:9092,kafka-2:9092', { clientId: 'shop' }))
const billing = defineModule('billing', {
  consumers: [on(OrderPaid, async (order) => console.log('paid', order.id))],
})

await serve(createApp({ bus, modules: [billing] }))
```

| Option | Use |
|---|---|
| `clientId` | The name in the logs of Kafka. Default: `wayu` |
| `prefix` | Goes before every topic name. Default: `events.` |
| `createTopics` | Creates missing topics at startup. For development. Default: `false` |
| `sasl` | `{ mechanism, username, password }`. The mechanism is `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `tls` | `true`, or the options of `tls.connect` in Node |

### Topics

Each event has a topic, and each consumer has one more for its dead letters. The module above needs `events.order.paid` and `events.order.paid.dead.billing`. When some are missing, the app does not start, and the error has the commands that create them. A topic you only publish to is checked at the first `publish`.

The number of partitions is the largest number of processes that can share the work. The commands in the error use 6. More partitions later move keys to other partitions, so pick enough at the start.

### Order

Name the field that keeps events in order with `key`. Events with the same value run one after the other, also when one of them has to try again. Events with other keys go on meanwhile. Without a key, events have no order.

### When processes come and go

- **A new process, or one that stops:** only the partitions that move stop for a moment, about a second. The process that has them first finishes what is running, for 15 seconds at most. Work that takes longer may run twice. So may finished events that came after one that is not done yet, such as one that waits for its next try: up to 1,000 per partition.
- **A process that crashed:** the others take over its partitions after 30 seconds. What it had finished shortly before may run twice.
- **A process that cannot reach Kafka for 30 seconds:** the others take over, as after a crash. What it finished during that time may run twice.
- **An event that never ends:** its partition stops after 1,000 more events. Put a time limit on calls to other systems.
- **An event that kills the process:** Kafka does not count tries, so the event comes back after each restart. Watch for restarts, and fix the handler.

## Redis

```ts
import { Redis } from 'ioredis'
import { createBus } from 'wayux'
import { redisBroker } from 'wayux/redis'

const bus = createBus(redisBroker(new Redis('redis://localhost:6379')))
```

`concurrency` on a consumer is also the number of events that one process takes at once, 10 by default. When handlers are quick, a higher number is faster: `on(OrderPaid, { concurrency: 100 }, handler)`. With `new Redis(url, { enableAutoPipelining: true })`, many events published at once leave together.

Other processes take over the work of a silent one after `takeover`, 30 seconds by default.

## Your own broker

A broker is an object with four methods, and `start` if it needs one:

```ts
import type { Broker } from 'wayux'

export function myBroker(): Broker {
  return {
    async start(topics) {
      // Check that all these topics exist. Runs before the app subscribes.
    },
    async publish(topic, message, { id, key, tx }) {
      if (tx) throw new Error('myBroker sends at once, so it cannot use "tx"')
      // Return only when the message is stored.
    },
    async subscribe(topic, group, concurrency, handle) {
      // Call handle(message, deliveries) for each message, for `concurrency` of them at once.
      return async () => {
        // Take no new messages, and wait for those that run.
      }
    },
    ready: async () => true, // false while there is no connection
    async close() {
      // Close the connections. Every app that uses this broker calls it.
    },
  }
}
```

- Every group gets every message. Inside a group, each message goes to one process.
- A message is done when `handle` resolves. Remember that only then.
- When `handle` rejects, the message comes back after a wait. This also happens when the app stops.
- `deliveries` is 1 the first time, and counts up when a message comes back. If your system cannot count, say so in your docs.
- `message` is text. Pass it on as it is. The `id` of a message is unique inside its topic.
- `ready` has to end, also without a connection. After 2 seconds it counts as not ready. While it still runs, Wayu waits 20 seconds before it calls it again.
- Wayu does the checks, the retries and the dead letters. A dead letter is a normal `publish` to `<event>.dead.<consumer>`.

The brokers in this repository all pass `contract()` in [`test/support/contract.ts`](../test/support/contract.ts). Copy it to test yours. To see what happens when processes are killed, add your broker to [`test/chaos/events.mjs`](../test/chaos/events.mjs).
