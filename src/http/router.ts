interface Node<T> {
  text: Map<string, Node<T>>
  param: Node<T> | null
  wildcard: T | null
  value: T | null
}

const createNode = <T>(): Node<T> => ({ text: new Map(), param: null, wildcard: null, value: null })

/** Exact text wins over `:param`, which wins over `*`. The order of routes never matters. */
export class Router<T> {
  readonly #exact = new Map<string, T>()
  readonly #root = createNode<T>()
  readonly #toText: (text: string) => string

  /** `toText` changes the fixed parts of a route path before they are compared. */
  constructor(toText = (text: string) => text) {
    this.#toText = toText
  }

  /** Returns the value for a path, creating it when needed. */
  add(path: string, create: () => T): T {
    if (/[:*]/.test(path)) return this.#addPattern(path, create)
    const text = this.#toText(path)
    const value = this.#exact.get(text) ?? create()
    this.#exact.set(text, value)
    return value
  }

  /** Fills `params` with the raw values, in order. */
  find(path: string, params: string[]): T | null {
    return this.#exact.get(path) ?? walk(this.#root, path, 1, params)
  }

  #addPattern(path: string, create: () => T): T {
    const parts = path.slice(1).split('/')
    let node = this.#root
    for (const [i, part] of parts.entries()) {
      if (part === '*') {
        if (i < parts.length - 1) throw new Error(`${path}: "*" must come last`)
        node.wildcard ??= create()
        return node.wildcard
      }
      node = part.startsWith(':')
        ? paramNode(node, part, path)
        : textNode(node, part, path, this.#toText)
    }
    node.value ??= create()
    return node.value
  }
}

function paramNode<T>(node: Node<T>, part: string, path: string): Node<T> {
  if (part === ':') throw new Error(`${path}: ":" needs a name`)
  node.param ??= createNode()
  return node.param
}

function textNode<T>(
  node: Node<T>,
  part: string,
  path: string,
  toText: (text: string) => string,
): Node<T> {
  if (/[:*]/.test(part)) throw new Error(`${path}: ":" and "*" must start a path segment`)
  const text = toText(part)
  const next = node.text.get(text) ?? createNode<T>()
  node.text.set(text, next)
  return next
}

// Tries the best match first and steps back when it leads nowhere.
function walk<T>(node: Node<T>, path: string, start: number, params: string[]): T | null {
  const slash = path.indexOf('/', start)
  const isLast = slash < 0
  const part = isLast ? path.slice(start) : path.slice(start, slash)
  const depth = params.length
  const follow = (next: Node<T>) => (isLast ? next.value : walk(next, path, slash + 1, params))

  const text = node.text.get(part)
  if (text) {
    const found = follow(text)
    if (found) return found
    params.length = depth
  }
  if (node.param && part) {
    params.push(part)
    const found = follow(node.param)
    if (found) return found
    params.length = depth
  }
  if (node.wildcard && start <= path.length) {
    params.push(path.slice(start))
    return node.wildcard
  }
  return null
}
