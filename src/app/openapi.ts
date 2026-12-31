import { errorsOf, order } from '../http/chain.ts'
import { route } from '../http/route.ts'
import type { AnyRoute } from '../http/route-types.ts'
import { hasFile } from '../schema/file.ts'
import { type JsonSchema, type Schema, toSchema } from '../schema/schema.ts'
import type { Shape } from '../schema/standard.ts'

export interface OpenApiInfo {
  title: string
  version: string
  description?: string
  servers?: { url: string }[]
}

/** Configuration for the reference page and its OpenAPI document. */
export interface DocsOptions extends OpenApiInfo {
  /** Reference page path. Defaults to `/docs`. */
  path?: string
}

const text = { type: 'string' }
const PROBLEM: JsonSchema = {
  type: 'object',
  required: ['type', 'title', 'status', 'code'],
  properties: {
    type: text,
    title: text,
    status: { type: 'integer' },
    code: text,
    detail: text,
    issues: {
      type: 'array',
      items: {
        type: 'object',
        properties: { in: text, path: { type: 'array', items: {} }, message: text },
      },
    },
  },
}
const PROBLEM_REF = { $ref: '#/components/schemas/Problem' }
const SUCCESS: Record<number, string> = {
  200: 'OK',
  201: 'Created',
  202: 'Accepted',
  204: 'No Content',
}

export function openapi(
  routes: readonly AnyRoute[],
  info: OpenApiInfo = { title: 'API', version: '0.0.0' },
): Record<string, unknown> {
  const { title, version, description, servers } = info
  // A Map, so a path such as /__proto__ cannot reach Object.prototype.
  const paths = new Map<string, Map<string, unknown>>()
  for (const route of routes) {
    const path = route.path.replace(/:([^/]+)/g, '{$1}').replace(/\*/g, '{rest}')
    const methods = paths.get(path) ?? new Map<string, unknown>()
    methods.set(route.method.toLowerCase(), operation(route))
    paths.set(path, methods)
  }
  return {
    openapi: '3.1.0',
    info: { title, version, ...(description !== undefined && { description }) },
    ...(servers && { servers }),
    paths: Object.fromEntries([...paths].map(([path, ops]) => [path, Object.fromEntries(ops)])),
    components: { schemas: { Problem: PROBLEM } },
  }
}

function operation(route: AnyRoute) {
  const { summary, description, tags, deprecated, body } = route.options
  const parameters = [
    ...pathParameters(route),
    ...namedParameters('query', route.options.query),
    ...namedParameters('cookie', route.options.cookies),
  ]
  return {
    ...(summary && { summary }),
    ...(description && { description }),
    ...(tags && { tags: [...tags] }),
    ...(deprecated && { deprecated: true }),
    ...(parameters.length && { parameters }),
    ...(body && { requestBody: requestBody(toSchema(body)) }),
    responses: responses(route, parameters.length > 0 || body !== undefined),
  }
}

function requestBody({ json, optional }: Schema) {
  const type = hasFile(json) ? 'multipart/form-data' : 'application/json'
  return { required: !optional, content: { [type]: { schema: json } } }
}

function pathParameters({ path, options }: AnyRoute) {
  return [...path.matchAll(/:([^/]+)|\*/g)].map(([, name]: string[]) => {
    const schema = name && options.params?.[name]
    return {
      name: name ?? 'rest',
      in: 'path',
      required: true,
      schema: schema ? toSchema(schema).json : text,
    }
  })
}

function namedParameters(place: 'query' | 'cookie', shape: Shape | undefined) {
  if (!shape) return []
  const { properties = {}, required = [] } = toSchema(shape).json as {
    properties?: Record<string, JsonSchema>
    required?: string[]
  }
  return Object.entries(properties).map(([name, schema]) => ({
    name,
    in: place,
    required: required.includes(name),
    schema,
  }))
}

function responses({ path, options }: AnyRoute, hasInput: boolean) {
  const errors = { ...errorsOf(order(options.use ?? []), options.errors, path) }
  const byStatus = new Map<number, string[]>(hasInput ? [[422, ['invalid_request']]] : [])
  for (const [code, status] of Object.entries(errors)) {
    byStatus.set(status, [code, ...(byStatus.get(status) ?? [])])
  }
  const { status = 200, returns } = options
  const json = returns && { schema: toSchema(returns).json }
  return {
    default: problem('Error', PROBLEM_REF),
    [status]: {
      description: SUCCESS[status] ?? 'Success',
      ...(json && { content: { 'application/json': json } }),
    },
    ...Object.fromEntries(
      [...byStatus].map(([status, codes]) => {
        const only = { properties: { code: { enum: codes } } }
        return [status, problem(codes.join(', '), { allOf: [PROBLEM_REF, only] })]
      }),
    ),
  }
}

const problem = (description: string, schema: object) => ({
  description,
  content: { 'application/problem+json': { schema } },
})

// To update: change the version, take the file's sha256 from jsDelivr, and run the docs page test.
const REFERENCE_SCRIPT =
  'https://cdn.jsdelivr.net/npm/@scalar/api-reference@1.89.0/dist/browser/standalone.js'
const REFERENCE_HASH = 'sha256-Ai3OecS0N3GsPMHi4ljGxiZ+q2g6qgA2npo1iqe6Hs0='

const DOCS_PAGE = `<!doctype html>
<html>
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width">
    <title>API reference</title>
  </head>
  <body>
    <script id="api-reference" data-url="__DOCUMENT_URL__"></script>
    <script src="${REFERENCE_SCRIPT}" integrity="${REFERENCE_HASH}" crossorigin="anonymous"></script>
  </body>
</html>`

/** Serves the document and a page to read it. */
export function docRoutes(routes: readonly AnyRoute[], info: DocsOptions): AnyRoute[] {
  const page = info.path ?? '/docs'
  if (
    !page.startsWith('/') ||
    page.includes('//') ||
    Array.from(page).some((char) => char.charCodeAt(0) < 32) ||
    /[\s?#\\:*<>"]/.test(page) ||
    page.split('/').some((part) => part === '.' || part === '..') ||
    /%(?![\da-f]{2})/i.test(page)
  ) {
    throw new Error('docs.path must be an absolute, fixed URL path')
  }
  const base = page.replace(/\/$/, '')
  const documentPath = (
    info.path === undefined ? '/openapi.json' : `${base}/openapi.json`
  ) as `/${string}`
  // Resolve against the browser's URL so a reverse proxy's prefix is retained.
  const relative =
    info.path === undefined || page.endsWith('/')
      ? 'openapi.json'
      : `${base.slice(base.lastIndexOf('/') + 1)}/openapi.json`
  const attribute = relative.replaceAll('&', '&amp;').replaceAll('"', '&quot;')
  const html = DOCS_PAGE.replace('__DOCUMENT_URL__', () => attribute)
  let json: string | undefined
  const headers = {
    'content-type': 'text/html;charset=utf-8',
    'content-security-policy': toDocsPolicy(info.servers ?? []),
  }
  return [
    route.get(documentPath, () => {
      json ??= JSON.stringify(openapi(routes, info))
      return new Response(json, { headers: { 'content-type': 'application/json' } })
    }),
    route.get(page as `/${string}`, () => new Response(html, { headers })),
  ]
}

// The page runs on the API's own origin: one pinned script, and calls only to the listed servers.
function toDocsPolicy(servers: readonly { url: string }[]): string {
  const origins = servers
    .filter((server) => URL.canParse(server.url))
    .map((server) => new URL(server.url).origin)
    .filter((origin) => origin.startsWith('http'))
  return [
    "default-src 'self'",
    `script-src ${REFERENCE_SCRIPT}`,
    "style-src 'self' 'unsafe-inline' https://fonts.scalar.com",
    "font-src 'self' data: https://fonts.scalar.com",
    "img-src 'self' data: https:",
    ["connect-src 'self'", ...new Set(origins)].join(' '),
    "worker-src 'self' blob:",
    "base-uri 'none'",
    "form-action 'none'",
    "frame-ancestors 'none'",
  ].join('; ')
}
