import { waitAtMost } from '../base/promise.ts'
import type { Stop } from '../events/broker.ts'
import type { Bus } from '../events/bus.ts'
import { type Observer, topicsOf } from '../events/consume.ts'
import type { Module } from './module.ts'

export interface Readiness {
  ok: boolean
  checks: Record<string, boolean>
}

const READY_TIMEOUT = 2_000
// A longer timer would fire at once.
const LONGEST_TIMER = 2_147_483_647

/** Starts and stops modules, their event handlers and the bus, in a safe order. */
export function createLifecycle(
  modules: readonly Module[],
  bus: Bus | undefined,
  observer: Observer,
) {
  checkModules(modules, bus)
  let started: Module[] = []
  let consumers: Stop[] = []

  const stop = async () => {
    const stopping = { consumers, modules: started.reverse() }
    started = []
    consumers = []
    await Promise.all(stopping.consumers.map((end) => end()))
    for (const m of stopping.modules) {
      // One broken module must not keep the others from closing.
      try {
        await m.stop?.()
      } catch (error) {
        console.error(error)
      }
    }
    await bus?.broker.close()
  }

  const start = async () => {
    try {
      for (const m of modules) {
        started.push(m)
        await m.start?.()
      }
      const topics = modules.flatMap((m) => (m.consumers ?? []).flatMap((x) => topicsOf(m.name, x)))
      await bus?.broker.start?.([...new Set(topics)])
      for (const { name, consumers: list } of modules) {
        if (bus && list?.length) consumers.push(await bus._listen(name, list, observer))
      }
    } catch (error) {
      await stop().catch(() => {})
      throw error
    }
  }

  const readyChecks = modules.flatMap((m) =>
    m.ready ? [{ name: m.name, isReady: createCheck(m.ready, m.readyTimeout) }] : [],
  )
  if (bus) readyChecks.push({ name: 'bus', isReady: createCheck(() => bus.broker.ready()) })

  const ready = async (): Promise<Readiness> => {
    const checks: Record<string, boolean> = {}
    const run = async ({ name, isReady }: (typeof readyChecks)[number]) => {
      const result = await isReady()
      // A module may be called "bus" too. Then both have to be ready.
      checks[name] = result && checks[name] !== false
    }
    await Promise.all(readyChecks.map(run))
    return { ok: Object.values(checks).every(Boolean), checks }
  }

  return { start, stop, ready }
}

/**
 * Not ready `ms` after the check began. Until it ends, all probes share that answer. One that
 * hangs for 10 times as long is given up, so a dead connection cannot keep the app out for good.
 */
function createCheck(check: () => unknown, ms = READY_TIMEOUT) {
  let answer: Promise<boolean> | undefined
  let start = 0
  const run = async () => {
    try {
      return (await check()) !== false
    } catch {
      return false
    }
  }
  return () => {
    if (answer && performance.now() - start < 10 * ms) return answer
    start = performance.now()
    let isReady = false
    const work = run().then((result) => {
      isReady = result
      if (answer === own) answer = undefined
    })
    const own: Promise<boolean> = waitAtMost(ms, work).then(() => isReady)
    answer = own
    return own
  }
}

function checkModules(modules: readonly Module[], bus: Bus | undefined) {
  const names = new Set<string>()
  for (const { name, consumers = [], readyTimeout = READY_TIMEOUT } of modules) {
    if (names.has(name)) throw new Error(`Module "${name}" is listed twice`)
    names.add(name)
    if (!(readyTimeout >= 1 && readyTimeout <= LONGEST_TIMER)) {
      throw new Error(
        `Module "${name}": "readyTimeout" must be milliseconds, from 1 to ${LONGEST_TIMER}`,
      )
    }
    if (consumers.length && !bus) {
      throw new Error(`Module "${name}" has consumers, so the app needs a "bus"`)
    }
    const keys = consumers.map((x) => `${x.event.name} ${x.options.name ?? ''}`)
    const twice = consumers.find((_, i) => keys.indexOf(keys[i]!) !== i)
    if (twice) {
      throw new Error(
        `Module "${name}" listens to "${twice.event.name}" twice. Give one of them a "name"`,
      )
    }
  }
}
