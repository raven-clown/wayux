import { isPromise, type Maybe } from '../base/promise.ts'
import { describe, type Schema, toSchema, validation } from '../schema/schema.ts'
import { type Context, HEADER_NAME, isSendable, type Reply } from './context.ts'
import { type Fail, toProblem } from './errors.ts'
import type { RouteOptions } from './route-types.ts'
import { isStream, streamReply } from './stream.ts'
import { discard, isBodyless, PLAIN_TEXT } from './web.ts'

/** Tells the app about an error the client must not see. */
export type Report = (error: unknown, c: Context) => void

/** Builds the function that turns a handler's result into a reply. */
export function sender({ returns, status: own }: RouteOptions, report: Report) {
  const schema = returns && toSchema(returns)
  const clean = (value: unknown) => (schema ? cleanWith(schema, value) : value)
  // The type of such a route tells the client to expect nothing.
  const bodyless = own && isBodyless(own) ? own : undefined

  return (c: Context, result: unknown): Reply => {
    if (result instanceof Response) return fromResponse(result)
    if (c.status === bodyless) return emptyReply(bodyless)
    if (isStream(result)) return streamReply(c, result, clean, report)
    const value = clean(result)
    if (value === undefined) return emptyReply(!own && c.status === 200 ? 204 : c.status)
    if (typeof value === 'string' && !schema) return reply(c.status, PLAIN_TEXT, value)
    return reply(c.status, 'application/json', JSON.stringify(value))
  }
}

const emptyReply = (status: number): Reply => ({ status, headers: {}, body: null })

const reply = (status: number, type: string, body: string): Reply => ({
  status,
  headers: { 'content-type': type },
  body,
})

export const problemReply = (fail: Fail): Reply =>
  reply(fail.status, 'application/problem+json', JSON.stringify(toProblem(fail)))

/** Drops undeclared fields. A wrong shape is a bug in the handler, so it throws. */
function cleanWith(schema: Schema, value: unknown): unknown {
  const v = validation()
  const out = schema.run(value, v)
  if (v.issues.length) {
    throw new TypeError(`The reply does not match "returns": ${describe(v.issues, 'value')}`)
  }
  return out
}

export function fromResponse(response: Response): Reply {
  const { 'set-cookie': _, ...headers } = Object.fromEntries(response.headers) as Reply['headers']
  const cookies = response.headers.getSetCookie()
  if (cookies.length) headers['set-cookie'] = cookies
  return { status: response.status, headers, body: response.body }
}

/** Adds headers from `c.set`, then runs the `after` hooks, newest first. */
export function finish(c: Context, reply: Reply): Maybe<Reply> {
  if (c._headers) addHeaders(reply.headers, c._headers)
  const hooks = c._after
  c._sent = c._headers
  c._headers = null
  c._after = null
  if (!hooks) return reply

  const fail = (i: number, error: unknown): never => {
    // The error reply gets the hooks that did not run yet, so none runs twice.
    hooks.length = i
    c._after = hooks
    if (reply.body instanceof ReadableStream) discard(reply.body)
    keepHeaders(c, reply)
    throw error
  }
  const runFrom = (start: number): Maybe<Reply> => {
    for (let i = start; i >= 0; i--) {
      let result: Maybe<void>
      try {
        result = hooks[i]!(reply)
      } catch (error) {
        return fail(i, error)
      }
      if (isPromise(result)) {
        return result.then(
          () => runFrom(i - 1),
          (error) => fail(i, error),
        )
      }
    }
    return reply
  }
  return runFrom(hooks.length - 1)
}

/**
 * Moves what the app set with `c.set` from a reply that failed to the error sent in its place,
 * as the hooks left it, and what it set since. A cache needs `vary` on any reply.
 */
export function keepHeaders(c: Context, { headers }: Reply): void {
  const { 'set-cookie': cookies = [], ...sent } = c._sent ?? {}
  const all: Reply['headers'] = {}
  for (const name of Object.keys(sent)) all[name] = headers?.[name] ?? []
  const last = [headers?.['set-cookie']].flat()
  all['set-cookie'] = [...cookies].filter((cookie) => last.includes(cookie))
  if (c._headers) addHeaders(all, c._headers)
  all.vary = [headers?.vary ?? [], c._headers?.vary ?? []].flat()

  // Only what every runtime sends. The error must not be refused as well.
  c._headers = {}
  for (const [name, value] of Object.entries(all)) {
    const good = [value].flat().filter(isSendable)
    if (!good.length || !HEADER_NAME.test(name)) continue
    c._headers[name] = name === 'set-cookie' ? good : good.join(', ')
  }
}

const ANSWER_HEADERS = [
  'content-type',
  'content-length',
  'content-encoding',
  'content-disposition',
  'content-language',
  'content-range',
  'transfer-encoding',
  'trailer',
  'etag',
  'last-modified',
  'expires',
]

/** These described the answer that failed, not the error sent in its place. */
export function dropAnswerHeaders(headers: Reply['headers'], { status }: Fail) {
  const range = headers['content-range']
  for (const name of ANSWER_HEADERS) delete headers[name]
  // A 416 uses it to say how long the whole thing is.
  if (range && status === 416) headers['content-range'] = range
  // A declared error may be cached on purpose. A crash never is.
  if (status === 500 && headers['cache-control']) headers['cache-control'] = 'no-store'
}

function addHeaders(to: Reply['headers'], headers: Reply['headers']) {
  const cookies = [...(to['set-cookie'] ?? []), ...(headers['set-cookie'] ?? [])]
  Object.assign(to, headers)
  if (cookies.length) to['set-cookie'] = cookies
}
