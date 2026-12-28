import { isPromise, type Maybe } from '../base/promise.ts'
import { type Middleware, type MiddlewareContext, middleware } from './middleware.ts'

const TOKEN = /^Bearer +(\S+) *$/i

type Empty = undefined | null | false | 0 | ''
type Accepted<R> = Exclude<Awaited<R>, boolean | null | undefined | void | Response>
type AddedBy<R> = [Accepted<R>] extends [never] ? {} : Present<Accepted<R>>
type Present<T> = { [K in keyof T]: Exclude<T[K], Empty> }

/**
 * Checks a bearer token: `bearer(async (token) => ({ user: await findUser(token) }))`.
 * Nothing, or an object with an empty value, is a 401. Keep `isAdmin: false` inside the user.
 */
export function bearer<R extends Maybe<object | boolean | null | undefined | void>>(
  check: (token: string, c: MiddlewareContext<[], {}>) => R,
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

/** `{ user: undefined }`, `{ user: [] }` and `{ user: {} }` are lookups that found nobody. */
function isRefused(found: unknown): boolean {
  if (!found) return true
  if (typeof found !== 'object' || found instanceof Response) return false
  const entries = Object.entries(found)
  const late = entries.find(([, value]) => isPromise(value))
  if (late) throw new TypeError(`"${late[0]}" is a promise, so bearer needs an await before it`)
  return !entries.length || entries.some(([, value]) => isEmpty(value))
}

function isEmpty(value: unknown): boolean {
  if (!value || typeof value !== 'object') return !value
  if (Array.isArray(value)) return !value.length
  // An instance of a class may keep everything in private fields, so it is never empty.
  const parent = Object.getPrototypeOf(value)
  return (parent === null || parent === Object.prototype) && !Object.keys(value).length
}
