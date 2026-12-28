import { defineSchema, issue, type JsonSchema, type Schema } from './schema.ts'

/** How each type starts, with one character per byte. */
const STARTS = {
  png: (head: string) => head.startsWith('\x89PNG\r\n\x1a\n'),
  jpeg: (head: string) => head.startsWith('\xff\xd8\xff'),
  webp: (head: string) => head.startsWith('RIFF') && head.startsWith('WEBP', 8),
  gif: (head: string) => head.startsWith('GIF87a') || head.startsWith('GIF89a'),
  pdf: (head: string) => head.startsWith('%PDF-'),
}
const LONGEST_START = 12

export type FileKind = keyof typeof STARTS
export interface FileOptions {
  /** Largest size in bytes. The whole body also has to fit in `bodyLimit`. */
  max?: number
  /** Checked by the first bytes. Without it, any file passes, and the client names its `type`. */
  types?: readonly [FileKind, ...FileKind[]]
}

const kinds = new WeakMap<Blob, FileKind | undefined>()

/** Looks at the first bytes. Called while the body is read, because a schema cannot wait. */
export async function readKind(file: Blob): Promise<void> {
  const bytes = new Uint8Array(await file.slice(0, LONGEST_START).arrayBuffer())
  const head = String.fromCharCode(...bytes)
  const names = Object.keys(STARTS) as FileKind[]
  kinds.set(
    file,
    names.find((name) => STARTS[name](head)),
  )
}

/** A file of a form, read into memory. Large ones should go to storage with a signed URL. */
export function file({ max = Infinity, types }: FileOptions = {}): Schema<Blob, File> {
  // Nothing is larger than NaN, so without this it would be no limit.
  if (!(max >= 0)) throw new Error('"max" of t.file must be a number of bytes')
  const unknown = types?.find((name) => !Object.hasOwn(STARTS, name))
  if (unknown) throw new Error(`t.file does not know the type "${unknown}"`)
  const json = { type: 'string', format: 'binary', ...(max !== Infinity && { maxLength: max }) }
  return defineSchema(json, (value, v) => {
    if (!(value instanceof Blob)) return issue(v, 'must be a file')
    if (value.size > max) return issue(v, `must be at most ${max} bytes`)
    if (!types) return value as File
    if (!kinds.has(value)) throw new TypeError('t.file can only check the files of a request body')
    const kind = kinds.get(value)
    if (!kind || !types.includes(kind)) return issue(v, `must be a ${types.join(' or ')} file`)
    return withType(value as File, kind === 'pdf' ? 'application/pdf' : `image/${kind}`)
  })
}

/** The client may call a real image "text/html", and code that stores the type would believe it. */
const withType = (file: File, type: string) =>
  file.type === type ? file : new File([file], file.name, { type, lastModified: file.lastModified })

/** Finds our files, and those of libraries that describe them the same way, such as Zod. */
export function hasFile(schema: JsonSchema): boolean {
  if (schema.format === 'binary') return true
  const { items, additionalProperties, anyOf, properties } = schema
  const several = [...((anyOf as unknown[]) ?? []), ...Object.values(properties ?? {})]
  const inside = [items, additionalProperties, ...several]
  return inside.some((json) => !!json && hasFile(json as JsonSchema))
}
