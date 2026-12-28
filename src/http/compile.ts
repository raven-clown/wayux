import { isPromise } from '../base/promise.ts'
import { chain, errorsOf, order, type Runner } from './chain.ts'
import type { Context } from './context.ts'
import { bodyReader, cookieReader, paramReader, queryReader } from './input.ts'
import type { AnyMiddleware } from './middleware.ts'
import { type Report, sender } from './reply.ts'
import type { AnyRoute } from './route-types.ts'
import { isBodyless } from './web.ts'

/** Does all the work it can at startup, so a request only runs what its route needs. */
export function compile(
  route: AnyRoute,
  shared: readonly AnyMiddleware[],
  limitOfApp: number,
  report: Report,
): Runner {
  const { options, handler } = route
  const { status, bodyLimit: limit = limitOfApp } = options
  const name = `${route.method} ${route.path}`
  if (options.body && route.method === 'GET') {
    throw new Error(`${name}: GET requests cannot have a body`)
  }
  // Nothing is larger than NaN, so a wrong limit would be no limit.
  if (!(limit >= 0)) throw new Error(`${name}: "bodyLimit" must be a number of bytes`)
  if (status !== undefined) checkStatus(status, options.returns !== undefined, name)
  const use = order([...shared, ...(options.use ?? [])])
  const readParams = paramReader(route.path, options.params, name)
  const readQuery = options.query && queryReader(options.query)
  const readCookies = options.cookies && cookieReader(options.cookies)
  const readBody = options.body && bodyReader(options.body, limit)
  const send = sender(options, report)

  const call = (c: Context) => {
    const result = handler(c)
    return isPromise(result) ? result.then((value) => send(c, value)) : send(c, result)
  }
  const run = chain(
    use,
    (c, values) => {
      if (readParams) c.params = readParams(values)
      if (readQuery) c.query = readQuery(c.search)
      if (readCookies) c.cookies = readCookies(c.header('cookie'))
      if (!readBody) return call(c)
      return readBody(c).then((body) => {
        c.body = body
        return call(c)
      })
    },
    errorsOf(use, options.errors, name),
  )
  return (c, values) => {
    c.route = route.path
    if (status) c.status = status
    return run(c, values)
  }
}

function checkStatus(status: number, hasReturns: boolean, name: string) {
  if (!Number.isInteger(status) || status < 200 || status > 299) {
    throw new Error(`${name}: "status" must be from 200 to 299. Errors go in "errors"`)
  }
  if (hasReturns && isBodyless(status)) {
    throw new Error(`${name}: a ${status} has no body, so remove "returns" or change "status"`)
  }
}
