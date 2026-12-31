const TRACEPARENT = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/
const ONLY_ZEROS = /^0+$/

// Runtimes keep random bytes ready for `randomUUID`, so it is faster than `getRandomValues`.
const newTrace = () => crypto.randomUUID().replaceAll('-', '')

/** Leaves out the middle, because a UUID has fixed bits there. */
function newSpan(): string {
  const id = crypto.randomUUID()
  return id.slice(0, 8) + id.slice(-8)
}

/** Continues a W3C trace with a new span, or starts a new trace. */
export function nextSpan(parent: string | null | undefined): string {
  const [, trace, , flags] = TRACEPARENT.exec(parent ?? '') ?? []
  if (!trace || ONLY_ZEROS.test(trace)) return `00-${newTrace()}-${newSpan()}-01`
  return `00-${trace}-${newSpan()}-${flags}`
}
