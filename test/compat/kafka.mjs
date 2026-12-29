// Sends one event through Kafka with one version of the client.
import { Admin } from '@platformatic/kafka'
import { createApp, createBus, defineModule, event, on, t } from 'wayux'
import { kafkaBroker } from 'wayux/kafka'

const servers = process.env.KAFKA_SERVERS
const Sent = event('sent', { n: t.int() })
const prefix = `compat-${crypto.randomUUID()}.`
const bus = createBus(kafkaBroker(servers, { prefix, createTopics: true }))
let resolve
const arrived = new Promise((r) => {
  resolve = r
})
const listener = defineModule('listener', {
  consumers: [on(Sent, ({ n }) => resolve(n))],
})
const app = createApp({ bus, modules: [listener] })
await app.start()
await bus.publish(Sent, { n: 7 })
if ((await arrived) !== 7) throw new Error('wrong event')
await app.stop()
const admin = new Admin({ clientId: 'compat', bootstrapBrokers: servers.split(',') })
const topics = (await admin.listTopics()).filter((name) => name.startsWith(prefix))
await admin.deleteTopics({ topics })
await admin.close()
console.log('ok')
