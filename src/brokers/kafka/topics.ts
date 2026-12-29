import type { Admin } from '@platformatic/kafka'
import { sleep } from '../../base/promise.ts'

export interface TopicOptions {
  /** For the command in the error. */
  readonly servers: string
  readonly create: boolean
}

/** At most this many processes can share the events of one type. */
const PARTITIONS = 6

/** Returns a function that rejects when Kafka does not have a topic. It asks once per topic. */
export function createTopicCheck(admin: Admin, { servers, create }: TopicOptions) {
  const checks = new Map<string, Promise<void>>()

  const check = async (topics: readonly string[]) => {
    const missing = await findMissing(admin, topics)
    if (!missing.length) return
    if (create) return createAll(admin, missing)
    const commands = missing.map(
      (topic) =>
        `  kafka-topics.sh --bootstrap-server ${servers} --create --topic ${topic} --partitions ${PARTITIONS}`,
    )
    throw new Error(
      `Kafka does not have these topics, or this user may not see them. Create them, or set "createTopics: true" for development:\n${commands.join('\n')}`,
    )
  }

  return async (topics: readonly string[]): Promise<void> => {
    const fresh = topics.filter((topic) => !checks.has(topic))
    if (fresh.length) {
      const running = check(fresh)
      for (const topic of fresh) checks.set(topic, running)
      // The topic may be there the next time.
      running.catch(() => {
        for (const topic of fresh) checks.delete(topic)
      })
    }
    await Promise.all(topics.map((topic) => checks.get(topic)))
  }
}

async function findMissing(admin: Admin, topics: readonly string[]): Promise<string[]> {
  try {
    const existing = new Set(await admin.listTopics())
    return topics.filter((topic) => !existing.has(topic))
  } catch (cause) {
    throw new Error(`Kafka cannot list its topics: ${findReason(cause)}`, { cause })
  }
}

/** The client wraps the first error several times, and only that one says what is wrong. */
function findReason(error: any): string {
  const inner = error?.errors?.[0] ?? error?.cause
  return inner ? findReason(inner) : String(error?.message ?? error)
}

async function createAll(admin: Admin, topics: string[]) {
  try {
    await admin.createTopics({ topics, partitions: PARTITIONS })
  } catch (cause) {
    // Another process may have been faster. Kafka lists a new topic only after a moment.
    let missing = topics
    for (let look = 0; look < 20 && missing.length; look++) {
      await sleep(100)
      missing = await findMissing(admin, topics)
    }
    if (!missing.length) return
    const problem = `Kafka did not create these topics: ${missing.join(', ')}`
    throw new Error(`${problem}. ${findReason(cause)}`, { cause })
  }
}
