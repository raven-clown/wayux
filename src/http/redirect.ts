const STATUSES = [301, 302, 303, 307, 308] as const

/** A Response the client types as `undefined`, because the answer is on another page. */
export interface Redirect extends Response {
  // Never set. It only tells this type from other responses.
  readonly _redirect: true
}

/**
 * Sends the caller to another path or URL: `redirect('/new', 301)`. The default is 302.
 * Check a location that comes from the request, or your site can send people anywhere.
 */
export function redirect(location: string, status: (typeof STATUSES)[number] = 302): Redirect {
  if (!STATUSES.includes(status)) {
    throw new TypeError(`redirect: the status must be 301, 302, 303, 307 or 308, not ${status}`)
  }
  // `Response.redirect` refuses a relative path on some runtimes.
  const headers = { location: location.replace(/[^\x21-\x7e]+/g, encodeURIComponent) }
  return new Response(null, { status, headers }) as Redirect
}
