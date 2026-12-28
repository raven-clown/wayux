import { isPromise, type Maybe } from '../base/promise.ts'
import { describe, type Schema, toSchema, validation } from '../schema/schema.ts'
import type { Context, Reply } from './context.ts'
import { type Fail, toProblem } from './errors.ts'
import type { RouteOptions } from './route-types.ts'
import { isStream, streamReply } from './stream.ts'
import { isBodyless, PLAIN_TEXT } from './web.ts'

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
  if (c._headers) addHeaders(reply, c._headers)
  const hooks = c._after
  // Cleared first, so a failing hook cannot make this run twice.
  c._headers = null
  c._after = null
  if (!hooks) return reply

  const runFrom = (start: number): Maybe<Reply> => {
    for (let i = start; i >= 0; i--) {
      const result = hooks[i]!(reply)
      if (isPromise(result)) return result.then(() => runFrom(i - 1))
    }
    return reply
  }
  return runFrom(hooks.length - 1)
}

function addHeaders(reply: Reply, headers: Reply['headers']) {
  const cookies = [...(reply.headers['set-cookie'] ?? []), ...(headers['set-cookie'] ?? [])]
  Object.assign(reply.headers, headers)
  if (cookies.length) reply.headers['set-cookie'] = cookies
}
