export type Maybe<T> = T | Promise<T>

/** Lets sync work stay sync, which saves a tick on every request. */
export const isPromise = (value: unknown): value is Promise<any> =>
  typeof value === 'object' && value !== null && typeof (value as any).then === 'function'

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

/** Goes on after `ms`, also when the work has not ended. Leaves no timer behind. */
export async function waitAtMost(ms: number, work: Promise<unknown>) {
  let timer: ReturnType<typeof setTimeout> | undefined
  const late = new Promise<void>((resolve) => {
    timer = setTimeout(resolve, ms)
  })
  await Promise.race([work, late]).finally(() => clearTimeout(timer))
}
