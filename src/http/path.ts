/** Always encoded in a path, like in browsers. Spaces, control characters and non-ASCII are too. */
const KEPT = '"#%/<>?\\^`{}'
const TO_CLEAN = /%([\da-f]{2})|["<>\\^`{}]/gi

/** A broken `%` could form a new code with the letters after it, once those are decoded. */
const isBroken = (path: string) => /%(?![\da-f]{2})/i.test(path) && /%[\da-f]{2}/i.test(path)

/** Gives every way to encode a path the same form, the one browsers send. */
export function cleanPath(path: string): string {
  // Such a path gets a 400, but middleware sees it first.
  if (isBroken(path)) return path
  return path.replace(TO_CLEAN, (found, hex?: string) => {
    const code = hex ? Number.parseInt(hex, 16) : found.charCodeAt(0)
    const char = String.fromCharCode(code)
    if (code > 0x20 && code < 0x7f && !KEPT.includes(char)) return char
    return `%${code.toString(16).toUpperCase().padStart(2, '0')}`
  })
}

/** False for almost every path. Only the others need the two functions around this one. */
export const isUnusual = (path: string) => /[^\w!$&'()*+,\-/:;=@[\]|~]/.test(path)

/** Two servers can read such a path in two ways. Browsers only send one with a broken `%`. */
export const isUnclear = (raw: string, clean: string) =>
  /\/\.\.?(\/|$)/.test(clean) || /[^!-~]/.test(raw) || isBroken(raw)
