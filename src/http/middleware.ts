import type { Context } from './context.ts'
import type { ErrorMap, Fail } from './errors.ts'

/** The parts of the context that are the same on every route. */
export type BaseContext = Omit<
  Context,
  'params' | 'query' | 'cookies' | 'body' | 'fail' | `_${string}`
>
export type FailFn<Code extends string> = {
  fail<C extends Code>(code: C, detail?: string): Fail<C>
}

export interface Middleware<Add = {}, Code extends string = never> {
  readonly run: (c: any) => unknown
  readonly use: readonly AnyMiddleware[]
  readonly errors: ErrorMap
  // Never set. They only carry types.
  readonly _add?: Add
  readonly _code?: Code
}
export type AnyMiddleware = Middleware<any, any>

type AddOf<M> = M extends Middleware<infer Add, any> ? Add : {}
export type CodeOf<M> = M extends Middleware<any, infer Code> ? Code : never
export type CodesIn<E> = E extends ErrorMap ? Extract<keyof E, string> : never
export type MergeAdds<U> = U extends readonly [infer First, ...infer Rest]
  ? AddOf<First> & MergeAdds<Rest>
  : {}

// A middleware that returns nothing on some paths gives optional values.
type Added<R, V = Awaited<R>> = [Extract<V, void | undefined>] extends [never]
  ? Values<V>
  : Partial<Values<V>>
type Values<V, X = Exclude<V, void | undefined | Response>> = [X] extends [never] ? {} : X

// Turns a name that Wayu uses itself into a message the editor can show.
export type CheckNames<R, K = TakenIn<Awaited<R>>> = [K] extends [never]
  ? unknown
  : `"c.${K & string}" belongs to Wayu, so use another name`
type TakenIn<V> = V extends Response
  ? never
  : V extends object
    ? Extract<keyof V, keyof Context>
    : never

export type MiddlewareContext<U extends readonly AnyMiddleware[], E> = BaseContext &
  MergeAdds<U> &
  FailFn<CodesIn<E> | CodeOf<U[number]>>

/**
 * Runs top to bottom. Return an object to add typed values to the context,
 * return a Response to stop here, or throw `c.fail(...)`.
 */
export function middleware<R>(
  run: (c: MiddlewareContext<[], {}>) => R & CheckNames<R>,
): Middleware<Added<R>>
export function middleware<
  const U extends readonly AnyMiddleware[] = [],
  const E extends ErrorMap = {},
  R = void,
>(
  options: { use?: U; errors?: E },
  run: (c: MiddlewareContext<U, E>) => R & CheckNames<R>,
): Middleware<Added<R> & MergeAdds<U>, CodesIn<E> | CodeOf<U[number]>>
export function middleware(a: any, b?: any): AnyMiddleware {
  const [options, run] = b ? [a, b] : [{}, a]
  return { run, use: options.use ?? [], errors: options.errors ?? {} }
}
