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
}

const NAME = /^[\w!#$%&'*+.^`|~-]+$/
const ATTRIBUTE = /^[\x20-\x3a\x3c-\x7e]+$/
const SAME_SITE = { strict: 'Strict', lax: 'Lax', none: 'None' }

/** One `set-cookie` header. A value of null deletes the cookie. */
export function toSetCookie(
  name: string,
  value: string | null,
  { maxAge, path = '/', domain, httpOnly = true, secure = true, sameSite = 'lax' }: CookieOptions,
): string {
  if (!NAME.test(name)) throw new TypeError(`"${name}" is not a valid cookie name`)
  if (maxAge !== undefined && !Number.isSafeInteger(maxAge)) {
    throw new TypeError(`Cookie "${name}": "maxAge" must be a whole number of seconds`)
  }
  for (const attribute of [path, domain]) {
    if (attribute !== undefined && !ATTRIBUTE.test(attribute)) {
      throw new TypeError(`Cookie "${name}": "${attribute}" cannot be used in a cookie`)
    }
  }
  const age = value === null ? 0 : maxAge
  return [
    `${name}=${encodeURIComponent(value ?? '')}`,
    age !== undefined && `Max-Age=${age}`,
    domain && `Domain=${domain}`,
    `Path=${path}`,
    httpOnly && 'HttpOnly',
    secure && 'Secure',
    `SameSite=${SAME_SITE[sameSite]}`,
  ]
    .filter(Boolean)
    .join('; ')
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
