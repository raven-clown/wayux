import type { Maybe } from '../base/promise.ts'
import { nextSpan } from '../base/trace.ts'
import { type CookieOptions, toSetCookie } from './cookies.ts'
import { type ErrorMap, Fail } from './errors.ts'
import { cleanPath, isUnusual } from './path.ts'

export type Method = 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE'
export type HeaderValue = string | string[]

/** The response before it is sent. `after` hooks may change any part of it. */
export interface Reply {
  status: number
  headers: Record<string, HeaderValue>
  body: string | Uint8Array | ReadableStream<Uint8Array> | null
}

export type AfterHook = (reply: Reply) => Maybe<void>

/** What a runtime adapter has to provide. */
export interface Source {
  readonly method: string
  /** Path and query string, such as `/users/1?full=true`. */
  readonly target: string
  readonly request: Request
  readonly signal: AbortSignal
  readonly ip: string | undefined
  header(name: string): string | null
  bytes(limit: number): Promise<Uint8Array>
  /** @internal Set by the app, for a reply the runtime refuses. */
  _context?: Context | undefined
}

const NO_ERRORS: ErrorMap = {}
/** Line breaks would start a new header. Text above U+00FF has no bytes in a header. */
const UNSENDABLE = /[^\t\x20-\x7e\x80-\xff]/
export const HEADER_NAME = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/

export const isSendable = (value: unknown): value is string =>
  typeof value === 'string' && !UNSENDABLE.test(value)

// Every field is set up front, so V8 keeps one fast shape for all requests.
export class Context {
  /** Status of a successful response. */
  status = 200
  params: any = undefined
  query: any = undefined
  cookies: any = undefined
  body: any = undefined
  /** The matched pattern, such as `/users/:id`. */
  route: string | undefined = undefined
  /** The path the route was found with, in one form: `/%61` is `/a`, but a space stays `%20`. */
  readonly path: string
  /** @internal The path as the client wrote it, when that is unusual. */
  readonly _raw: string | undefined = undefined
  /** @internal */ _search: string | undefined = undefined
  /** @internal */ _source: Source
  /** @internal */ _errors: ErrorMap = NO_ERRORS
  /** @internal */ _headers: Record<string, HeaderValue> | null = null
  /** @internal Those the reply already has. Undefined until the hooks begin. */
  _sent: Record<string, HeaderValue> | null | undefined = undefined
  /** @internal */ _after: AfterHook[] | null = null
  /** @internal */ _trace: string | undefined = undefined

  /** `path` is for a runtime that already knows it. `usual` holds paths that need no check. */
  constructor(source: Source, path?: string, usual?: ReadonlySet<string>) {
    this._source = source
    if (path !== undefined) {
      this.path = path
      return
    }
    const { target } = source
    const mark = target.indexOf('?')
    const written = mark < 0 ? target : target.slice(0, mark)
    this._search = mark < 0 ? '' : target.slice(mark + 1)
    if (!usual?.has(written) && isUnusual(written)) this._raw = written
    this.path = this._raw === undefined ? written : cleanPath(written)
  }

  /** Raw query string without the `?`. */
  get search(): string {
    this._search ??= searchOf(this._source.target)
    return this._search
  }

  get method(): string {
    return this._source.method
  }

  /** The standard Request, built only if you ask for it. */
  get req(): Request {
    return this._source.request
  }

  /** Aborts when the client goes away. */
  get signal(): AbortSignal {
    return this._source.signal
  }

  get ip(): string | undefined {
    return this._source.ip
  }

  /** W3C trace context. Continues the caller's trace when there is one. */
  get traceparent(): string {
    this._trace ??= nextSpan(this._source.header('traceparent'))
    return this._trace
  }

  /** Reads a request header. */
  header(name: string): string | null {
    return this._source.header(name)
  }

  /** Sets a response header. `set-cookie` adds up instead of replacing. */
  set(name: string, value: string): void {
    // Thrown here, inside the handler, so it becomes a plain 500 and reaches onError.
    if (UNSENDABLE.test(value))
      throw new TypeError(`Header "${name}" has a value that cannot be sent`)
    this._headers ??= {}
    const key = name.toLowerCase()
    if (key !== 'set-cookie') this._headers[key] = value
    else this._headers[key] = [...(this._headers[key] ?? []), value]
  }

  /** Sets a cookie that scripts and plain http cannot read. A value of null deletes it. */
  cookie(name: string, value: string | null, options: CookieOptions = {}): void {
    this.set('set-cookie', toSetCookie(name, value, options))
  }

  /** Runs when the reply is ready, errors included. The last one added runs first. */
  after(hook: AfterHook): void {
    // Too late once the hooks began. Failing hooks that add more would never end.
    if (this._sent !== undefined) return
    this._after ??= []
    this._after.push(hook)
  }

  /** Creates a declared error: `throw c.fail('not_found')`. */
  fail(code: string, detail?: string): Fail {
    const status = this._errors[code]
    if (!status) throw new TypeError(`Error code "${code}" is not declared in "errors"`)
    return new Fail(code, status, detail)
  }
}

function searchOf(target: string): string {
  const mark = target.indexOf('?')
  return mark < 0 ? '' : target.slice(mark + 1)
}

const sample = new Context({ target: '/' } as Source)
/** Names a middleware may not replace. */
export const RESERVED: ReadonlySet<string> = new Set([
  '__proto__',
  ...Object.keys(sample),
  ...Object.getOwnPropertyNames(Context.prototype),
])
