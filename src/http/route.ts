import type { Simplify } from '../schema/standard.ts'
import type { Method } from './context.ts'
import type { AnyMiddleware } from './middleware.ts'
import type { AnyRoute, DefineRoute, PathLike, PathParam, Route } from './route-types.ts'

export interface RouteBuilder<Pre extends readonly AnyMiddleware[] = []> {
  get: DefineRoute<'GET', Pre>
  post: DefineRoute<'POST', Pre>
  put: DefineRoute<'PUT', Pre>
  patch: DefineRoute<'PATCH', Pre>
  delete: DefineRoute<'DELETE', Pre>
  /** Routes that share middleware: `const authed = route.with(auth)`. */
  with<const U extends readonly AnyMiddleware[]>(...use: U): RouteBuilder<[...Pre, ...U]>
}

function createBuilder(pre: readonly AnyMiddleware[]): RouteBuilder<any> {
  const define =
    (method: Method) =>
    (path: string, a: any, b?: any): AnyRoute => {
      const [own, handler] = b ? [a, b] : [{}, a]
      const options = pre.length ? { ...own, use: [...pre, ...(own.use ?? [])] } : own
      return { kind: 'route', method, path, options, handler }
    }
  return {
    get: define('GET'),
    post: define('POST'),
    put: define('PUT'),
    patch: define('PATCH'),
    delete: define('DELETE'),
    with: (...use: AnyMiddleware[]) => createBuilder([...pre, ...use]),
  } as RouteBuilder<any>
}

export const route: RouteBuilder = createBuilder([])

export interface Group<R extends AnyRoute = AnyRoute> {
  readonly kind: 'group'
  readonly routes: readonly AnyRoute[]
  readonly _route?: R
}
export type RouteItem = AnyRoute | Group

export type RouteOf<X> = X extends Group<infer R> ? R : X extends AnyRoute ? X : never
type JoinPath<A extends string, B extends string> = B extends '/' ? A : `${A}${B}`
type Prefixed<A extends string, R> =
  R extends Route<infer M, infer P, infer I, infer O, infer C>
    ? Route<M, JoinPath<A, P>, WithParams<A, I>, O, C>
    : never
// The client fills the whole path, so it has to know the params of the prefix too.
type WithParams<A extends string, I> = [PathParam<A>] extends [never]
  ? I
  : Simplify<Omit<I, 'params'> & { params: Simplify<Record<PathParam<A>, string> & ParamsOf<I>> }>
type ParamsOf<I> = I extends { params: infer Own } ? Own : {}

/**
 * Puts routes under a shared path: `group('/admin', [listUsers, removeUser])`.
 * With a param in the prefix, clients have to send it. The handler type only knows its own path.
 */
export function group<const A extends PathLike, const R extends readonly RouteItem[]>(
  prefix: A,
  routes: R,
): Group<Prefixed<A, RouteOf<R[number]>>>
/** With middleware for all of its routes: `group('/api', [auth], (r) => [r.get('/me', getMe)])`. */
export function group<
  const A extends PathLike,
  const U extends readonly AnyMiddleware[],
  const R extends readonly RouteItem[],
>(prefix: A, use: U, routes: (r: RouteBuilder<[...U]>) => R): Group<Prefixed<A, RouteOf<R[number]>>>
export function group(prefix: string, a: readonly any[], build?: (r: any) => readonly RouteItem[]) {
  const routes = flatten(build ? build(createBuilder(a)) : a)
  if (build) for (const r of routes) checkUse(r, a, prefix)
  const prefixed = routes.map((r) => ({
    ...r,
    path: r.path === '/' ? prefix : prefix + r.path,
  }))
  return { kind: 'group', routes: prefixed } as Group<any>
}

/** A route made without `r` would be open to everyone, and nobody would notice. */
function checkUse(
  { method, path, options }: AnyRoute,
  use: readonly AnyMiddleware[],
  prefix: string,
) {
  if (use.every((m) => options.use?.includes(m))) return
  throw new Error(
    `${method} ${path} does not run the middleware of its group "${prefix}". Make it with the "r" that the group gives you`,
  )
}

export const flatten = (items: readonly RouteItem[]): AnyRoute[] =>
  items.flatMap((item) => (item.kind === 'group' ? [...(item as Group).routes] : item))
