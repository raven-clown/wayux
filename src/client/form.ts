/** Gives a form for a body that is one or has a file in a field. JSON cannot carry a file. */
export function toForm(body: unknown): FormData | URLSearchParams | undefined {
  if (body instanceof FormData || body instanceof URLSearchParams) return body
  if (typeof body !== 'object' || body === null) return undefined
  const fields = Object.entries(body)
  if (!fields.some(([, value]) => toList(value).some((item) => item instanceof Blob))) {
    return undefined
  }
  const form = new FormData()
  for (const [name, value] of fields) {
    if (value === undefined) continue
    for (const item of toList(value)) {
      // Bun sends a blob without a name as a file that has none.
      if (item instanceof Blob) form.append(name, item, (item as File).name ?? 'blob')
      else form.append(name, toText(name, item))
    }
  }
  return form
}

const toList = (value: unknown): readonly unknown[] => (Array.isArray(value) ? value : [value])

function toText(name: string, value: unknown): string {
  const plain = value instanceof Date ? value.toJSON() : value
  if (plain === undefined || typeof plain === 'object') {
    throw new TypeError(`"${name}" does not fit in a form, which only has text and files`)
  }
  return String(plain)
}
