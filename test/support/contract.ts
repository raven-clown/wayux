import assert from 'node:assert/strict'
import { type Broker, createApp, createBus, defineModule, event, on, t } from '../../src/index.ts'
import { until } from './until.ts'

export const Placed = event(
  'placed',
  { id: t.int(), note: t.optional(t.string(), '-') },
  { key: 'id' },
)
const Cancelled = event('cancelled', { id: t.int() })

/** Every broker has to pass this. */
export async function contract(make: () => Broker, dead: (group: string) => Promise<number>) {
  const bus = createBus(refuseFirstDeadLetter(make()))
  const log: string[] = []
  const errors: unknown[] = []
  let failures = 0
  const app = createApp({
    bus,
    onError: (e) => errors.push(e),
    modules: [
      defineModule('a', {
        consumers: [
          on(Placed, (d, i) => {
            log.push(`a${d.id}${d.note}#${i.attempt}`)
          }),
          on(Placed, { name: 'copy' }, (d) => void log.push(`copy${d.id}`)),
        ],
      }),
      defineModule('b', {
        consumers: [
          on(Placed, { retries: 2, backoff: 1 }, (d) => {
            if (d.id === 2 && failures++ < 2) throw new Error('later')
            if (d.id === 3) throw new Error('never')
            log.push(`b${d.id}`)
          }),
          on(Cancelled, (_, i) => void log.push(`cancelled ${i.id}`)),
        ],
      }),
    ],
  })
  await app.start()
  try {
    assert.equal((await app.ready()).ok, true)
    await assert.rejects(bus.publish(Placed, { id: 'x' as any }), /id must be an integer/)
    for (const id of [1, 2, 3]) await bus.publish(Placed, { id }, { id: `order-${id}` })
    // The same id as another event, but of a different type.
    await bus.publish(Cancelled, { id: 1 }, { id: 'order-1' })
    const expected = ['a1-#1', 'a2-#1', 'a3-#1', 'b1', 'b2']
    expected.push('cancelled order-1', 'copy1', 'copy2', 'copy3')
    // Event 3 fails, its dead letter is refused, and it has to come back and fail once more.
    await until(() => log.length === expected.length && errors.length === 3)
    assert.deepEqual([...log].sort(), expected)
    // `onError` runs before the dead letter is stored.
    await until(async () => (await dead('b')) > 0, 2000)
    assert.equal(await dead('b'), 1)
  } finally {
    await app.stop()
  }
}

function refuseFirstDeadLetter(broker: Broker): Broker {
  let isFirst = true
  return {
    ...broker,
    async publish(topic, message, options) {
      if (isFirst && topic.includes('.dead.')) {
        isFirst = false
        throw new Error('no room for a moment')
      }
      await broker.publish(topic, message, options)
    },
  }
}
