export interface CookieOptions {
  /** How long the browser keeps it, in seconds. Without it, until the browser closes. */
  readonly maxAge?: number
  /** Default: `/`, so the whole site gets it. */
  readonly path?: string
  /** Default: only the host that sets it. A domain also gives it to every subdomain. */
  readonly domain?: string
  /** Hides it from scripts in the page. Default: true. */
  readonly httpOnly?: boolean
  /** Only over https, and on `http://localhost`. Default: true. */
  readonly secure?: boolean
  /** When other sites may cause it to be sent. Default: `lax`. */
  readonly sameSite?: 'strict' | 'lax' | 'none'
  /**
   * For a page inside other sites: each of them gets its own cookie. Needs `secure`, and
   * `sameSite: 'none'` to work there. Pass both again to delete the cookie. Default: false.
   */
  readonly partitioned?: boolean
}

type Filled = {
  [K in keyof Required<CookieOptions>]: K extends 'maxAge' | 'domain'
    ? CookieOptions[K] | undefined
    : Required<CookieOptions>[K]
}

const NAME = /^[\w!#$%&'*+.^`|~-]+$/
const ATTRIBUTE = /^[\x20-\x3a\x3c-\x7e]+$/
/** Browsers drop a cookie that is larger. */
const MAX_SIZE = 4096
const SAME_SITE = { strict: 'Strict', lax: 'Lax', none: 'None' }

/** One `set-cookie` header. A value of null deletes the cookie. */
export function toSetCookie(
  name: string,
  value: string | null,
  {
    maxAge,
    path = '/',
    domain,
    httpOnly = true,
    secure = true,
    sameSite = 'lax',
    partitioned = false,
  }: CookieOptions,
): string {
  if (!NAME.test(name)) throw new TypeError(`"${name}" is not a valid cookie name`)
  const problem = findProblem(name, {
    maxAge,
    path,
    domain,
    httpOnly,
    secure,
    sameSite,
    partitioned,
  })
  if (problem) throw new TypeError(`Cookie "${name}": ${problem}`)
  const text = encodeURIComponent(value ?? '')
  if (name.length + text.length > MAX_SIZE) {
    throw new TypeError(`Cookie "${name}": the name and the value are over ${MAX_SIZE} bytes`)
  }
  const age = value === null ? 0 : maxAge
  return [
    `${name}=${text}`,
    age !== undefined && `Max-Age=${age}`,
    domain && `Domain=${domain}`,
    `Path=${path}`,
    httpOnly && 'HttpOnly',
    secure && 'Secure',
    partitioned && 'Partitioned',
    `SameSite=${SAME_SITE[sameSite]}`,
  ]
    .filter(Boolean)
    .join('; ')
}

/** Browsers drop these cookies without a word, so say it here. */
function findProblem(name: string, options: Filled): string | undefined {
  const { maxAge, path, domain, secure, sameSite, partitioned } = options
  if (maxAge !== undefined && !Number.isSafeInteger(maxAge)) {
    return '"maxAge" must be a whole number of seconds'
  }
  const bad = [path, domain].find((text) => text !== undefined && !ATTRIBUTE.test(text))
  if (bad !== undefined) return `"${bad}" cannot be used in a cookie`
  if (!Object.hasOwn(SAME_SITE, sameSite)) return '"sameSite" must be strict, lax or none'
  if (!secure && sameSite === 'none') return '"sameSite: none" needs "secure"'
  if (!secure && partitioned) return '"partitioned" needs "secure"'
  if (!secure && /^__(Secure|Host)-/i.test(name)) return 'this name needs "secure"'
  if (/^__Host-/i.test(name) && (domain || path !== '/')) {
    return 'this name needs the path "/" and no domain'
  }
  return undefined
}

export function parseCookies(header: string | null): Record<string, string> {
  const out: Record<string, string> = Object.create(null)
  if (!header) return out
  for (const pair of header.split(';')) {
    const eq = pair.indexOf('=')
    if (eq < 0) continue
    const name = pair.slice(0, eq).trim()
    // Browsers send the one with the closest path first.
    if (name in out) continue
    out[name] = decode(pair.slice(eq + 1).trim())
  }
  return out
}

function decode(value: string): string {
  const text = value.length > 1 && /^".*"$/.test(value) ? value.slice(1, -1) : value
  if (!text.includes('%')) return text
  try {
    return decodeURIComponent(text)
  } catch {
    // Set by something that does not encode, so it means what it says.
    return text
  }
}
