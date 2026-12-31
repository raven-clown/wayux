import { middleware } from './middleware.ts'

export interface RequestIdOptions {
  /** The header the id is read from and written to. Default: `x-request-id`. */
  header?: string
}

/** Visible ASCII only, so an incoming id cannot write its own lines into your logs. */
const ID = /^[\x21-\x7e]{1,128}$/
const HEADER_NAME = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/

const isUsable = (id: unknown): id is string => typeof id === 'string' && ID.test(id)

/**
 * Keeps a usable incoming id, makes a new one otherwise, puts it on the reply.
 * Put it first in `use`; use the same one in `route.with(ids)` for the type.
 */
export function requestId(options: RequestIdOptions = {}) {
  const header = (options.header ?? 'x-request-id').toLowerCase()
  if (!HEADER_NAME.test(header)) {
    throw new Error(`requestId: "${options.header}" is not a header name`)
  }
  return middleware((c) => {
    // A second requestId() goes on with the id of the first.
    const known = [c.header(header), (c as { requestId?: unknown }).requestId]
    const id = known.find(isUsable) ?? crypto.randomUUID()
    c.set(header, id)
    // Wins over a route that sets the same header itself.
    c.after(({ headers }) => {
      headers[header] = id
    })
    return { requestId: id }
  })
}
