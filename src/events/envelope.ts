import { nextSpan } from '../base/trace.ts'
import type { BrokerMessage } from './broker.ts'
import { checkEvent, type EventInfo, type EventType, keyOf, toText } from './event.ts'

/** CloudEvents 1.0 as JSON, so other systems can read it too. */
interface Envelope {
  specversion: '1.0'
  id: string
  source: string
  type: string
  time: string
  datacontenttype: 'application/json'
  traceparent: string
  partitionkey?: string | undefined
  data: unknown
}

interface Meta {
  id: string
  source: string
  parent: string | undefined
}

interface Sealed {
  message: string
  options: BrokerMessage
}

/** Checks the data and wraps it for sending. */
export function seal(type: EventType, data: unknown, { id, source, parent }: Meta): Sealed {
  if (!id) throw new TypeError(`Event "${type.name}" needs an "id" that is not empty`)
  const clean = checkEvent(type, data)
  const key = keyOf(type, clean)
  const head: Omit<Envelope, 'data'> = {
    specversion: '1.0',
    id,
    source,
    type: type.name,
    time: new Date().toISOString(),
    datacontenttype: 'application/json',
    traceparent: nextSpan(parent),
    partitionkey: key,
  }
  const wire = toWire(type, clean)
  const text = JSON.stringify(head)
  const message = wire === undefined ? text : `${text.slice(0, -1)},"data":${wire}}`
  return { message, options: toOptions(id, key) }
}

/** The clean data as JSON. The consumer checks it again, so it has to pass there too. */
function toWire(type: EventType, clean: unknown): string | undefined {
  const wire = JSON.stringify(clean)
  try {
    checkEvent(type, wire === undefined ? undefined : JSON.parse(wire))
  } catch (cause) {
    const reason = `Event "${type.name}" cannot be read by its consumers, because its schema refuses its own result as JSON`
    throw new TypeError(`${reason}: ${(cause as Error).message}`, { cause })
  }
  return wire
}

const toOptions = (id: string, key: string | undefined): BrokerMessage =>
  key === undefined ? { id } : { id, key }

export interface Opened {
  info: EventInfo
  /** For sending the message on, such as to the dead letters. */
  options: BrokerMessage
  data?: unknown
  error?: unknown
}

/** Never throws. A broken message gets a new id, for the error report and its dead letter. */
export function open(type: EventType, message: string): Opened {
  let opened: Opened | undefined
  try {
    const { time, traceparent, data, partitionkey, ...envelope } = JSON.parse(message) as Envelope
    const id = readId(envelope.id)
    opened = toOpened(type, { id, time, traceparent, key: toText(partitionkey) })
    // A new id on every delivery would let handlers repeat work that is done.
    if (!id) throw new TypeError(`Event "${type.name}" arrived without a usable "id"`)
    opened.data = checkEvent(type, data)
    return opened
  } catch (error) {
    return { ...(opened ?? toOpened(type, {})), error }
  }
}

interface Head {
  id?: string | undefined
  time?: string
  traceparent?: string
  key?: string | undefined
}

function toOpened({ name }: EventType, head: Head): Opened {
  const { id = crypto.randomUUID(), time = '', traceparent, key } = head
  const info = { id, name, time, attempt: 1, traceparent: nextSpan(traceparent) }
  return { info, options: toOptions(id, key) }
}

/** JSON rounds large numbers, so two events could get the same id. */
const readId = (id: unknown) =>
  typeof id === 'number' && !Number.isSafeInteger(id) ? undefined : toText(id)
