import { isPromise } from '../base/promise.ts'
import {
  type CheckNames,
  type Middleware,
  type MiddlewareContext,
  middleware,
} from './middleware.ts'

const TOKEN = /^Bearer +(\S+) *$/i

type Accepted<R> = Exclude<Awaited<R>, boolean | null | undefined | void | Response>
type AddedBy<R> = [Accepted<R>] extends [never] ? {} : Present<Accepted<R>>
type Present<T> = { [K in keyof T]: NonNullable<T[K]> }

// Turns a forgotten await into a message the editor can show.
type CheckAwaited<R, K = LateIn<Accepted<R>>> = [K] extends [never]
  ? unknown
  : `"${K & string}" is a promise, so it needs an await`
type LateIn<V> = V extends object
  ? {
      [K in keyof V]-?: unknown extends V[K] ? never : IsLate<V[K]> extends true ? K : never
    }[keyof V]
  : never
type IsLate<V> = [Extract<V, PromiseLike<any>>] extends [never] ? false : true

/**
 * Checks a bearer token: `bearer(async (token) => ({ user: await findUser(token) }))`.
 * What you return is added to the context. Nothing, false or a missing value in it is a 401.
 */
export function bearer<R>(
  check: (token: string, c: MiddlewareContext<[], {}>) => R & CheckNames<R> & CheckAwaited<R>,
): Middleware<AddedBy<R>, 'unauthorized'> {
  return middleware({ errors: { unauthorized: 401 } }, (c) => {
    const refuse = () => {
      c.set('www-authenticate', 'Bearer')
      return c.fail('unauthorized')
    }
    const accept = (found: unknown) => {
      if (isRefused(found)) throw refuse()
      return found === true ? undefined : found
    }
    const token = TOKEN.exec(c.header('authorization') ?? '')?.[1]
    if (!token) throw refuse()
    const found: unknown = check(token, c)
    return isPromise(found) ? found.then(accept) : accept(found)
  }) as Middleware<any, any>
}

/** `{ user: undefined }` is a lookup that found nobody, so it must not let anyone in. */
function isRefused(found: unknown): boolean {
  if (!found) return true
  if (typeof found !== 'object' || found instanceof Response) return false
  const entries = Object.entries(found)
  const late = entries.find(([, value]) => isPromise(value))
  if (late) throw new TypeError(`"${late[0]}" is a promise, so bearer needs an await before it`)
  return !entries.length || entries.some(([, value]) => value === undefined || value === null)
}
