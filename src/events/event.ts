import { describe, type Schema, toSchema, validation } from '../schema/schema.ts'
import type { Out, SchemaLike } from '../schema/standard.ts'

export interface EventType<Name extends string = string, S extends SchemaLike = SchemaLike> {
  readonly name: Name
  readonly data: S
  readonly key?: string
}

export interface EventOptions<S extends SchemaLike = SchemaLike> {
  /**
   * The field that keeps events in order, such as `id`: events with the same value are handled one
   * after the other, where the broker supports it. Memory and Redis do not.
   */
  readonly key?: KeyOf<Out<S>>
}

/** Names of fields that always hold text or a number once the data is checked. */
type KeyOf<Data> = [Data] extends [readonly unknown[]]
  ? never
  : [Data] extends [object]
    ? keyof { [K in keyof Data as KeyIf<Data, K>]: K } & string
    : never
// Leaves out index signatures, because a record may not have the field, and `any`.
type KeyIf<Data, K extends keyof Data> =
  {} extends Record<K, 1>
    ? never
    : 0 extends 1 & Data[K]
      ? never
      : [Data] extends [Record<K, string | number>]
        ? K
        : never

/** Declares an event once. Publishers and consumers share its type and its checks. */
export const event = <const Name extends string, const S extends SchemaLike>(
  name: Name,
  data: S,
  options: EventOptions<S> = {},
): EventType<Name, S> => ({ ...options, name, data })

export interface EventInfo {
  /** The same on every retry, so use it to skip work that is already done. */
  readonly id: string
  readonly name: string
  readonly time: string
  /** 1 on the first try. */
  readonly attempt: number
  readonly traceparent: string
}

export interface ConsumerOptions {
  /** Needed only when one module listens to the same event twice. */
  readonly name?: string
  /** Extra tries before the event goes to the dead letters. Default: 5. */
  readonly retries?: number
  /** Wait before the first retry, in ms. Doubles each time, up to a minute. Default: 200. */
  readonly backoff?: number
  /** Events handled at the same time, per process. Default: 10. */
  readonly concurrency?: number
}

export interface Consumer {
  readonly event: EventType
  readonly options: ConsumerOptions
  readonly handler: (data: any, info: EventInfo) => unknown
}

type Handler<E extends EventType> = (data: Out<E['data']>, info: EventInfo) => unknown

/** Handles an event: `on(OrderPaid, async (order) => { ... })`. */
export function on<E extends EventType>(type: E, handler: Handler<E>): Consumer
export function on<E extends EventType>(
  type: E,
  options: ConsumerOptions,
  handler: Handler<E>,
): Consumer
export function on(type: EventType, a: any, b?: any): Consumer {
  const [options, handler] = b ? [a, b] : [{}, a]
  return { event: type, options, handler }
}

const schemas = new WeakMap<EventType, Schema>()

/** Returns clean data, or throws with every problem. */
export function checkEvent(type: EventType, data: unknown): unknown {
  const schema = schemas.get(type) ?? toSchema(type.data)
  schemas.set(type, schema)
  const v = validation()
  const out = schema.run(data, v)
  if (v.issues.length) {
    throw new TypeError(`Event "${type.name}" is not valid: ${describe(v.issues, 'data')}`)
  }
  return out
}

/** Reads the key from checked data. Events without one would lose their order in silence. */
export function keyOf({ name, key }: EventType, data: any): string | undefined {
  if (key === undefined) return undefined
  const value = toText(data?.[key])
  if (value) return value
  throw new TypeError(`Event "${name}" needs text or a number in "${key}", because it is the key`)
}

/** Text that is not empty, or a number as text. */
export const toText = (value: unknown): string | undefined =>
  typeof value === 'number' || (typeof value === 'string' && value) ? String(value) : undefined
