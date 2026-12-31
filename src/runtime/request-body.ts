import { Fail } from '../http/errors.ts'

/** The part of Node's request that a body needs. */
interface Incoming {
  readonly readableEnded: boolean
  readonly destroyed: boolean
  on(event: string, listener: (value: any) => void): unknown
  off(event: string, listener: (value: any) => void): unknown
  pause(): unknown
  resume(): unknown
}

export const cutShort = () => new Fail('invalid_request', 400, 'The body was cut short')
export const alreadyRead = () =>
  new Error(
    'Something read the request body before the route did, such as express.json() or a middleware',
  )

/** The body as a web stream. Closing it leaves the connection open for the reply. */
export function toBody(input: Incoming): ReadableStream<Uint8Array> {
  let isStarted = false
  let stop = () => {}
  const start = (controller: ReadableStreamDefaultController<Uint8Array>) => {
    // None of the events below would come any more.
    if (input.readableEnded) return controller.error(alreadyRead())
    if (input.destroyed) return controller.error(cutShort())
    const onData = (chunk: Uint8Array) => {
      input.pause()
      controller.enqueue(toPlain(chunk))
    }
    const onEnd = () => controller.close()
    const onCut = () => {
      // An error now would drop what was not read yet.
      if (!input.readableEnded) controller.error(cutShort())
    }
    stop = () => {
      input.off('data', onData)
      input.off('end', onEnd)
      input.pause()
    }
    input.on('data', onData)
    input.on('end', onEnd)
    input.on('error', onCut)
    input.on('close', onCut)
  }
  return new ReadableStream<Uint8Array>(
    {
      pull(controller) {
        if (!isStarted) start(controller)
        isStarted = true
        input.resume()
      },
      cancel: () => stop(),
    },
    // Takes nothing until somebody reads, so looking at `c.req` leaves the body for the route.
    { highWaterMark: 0 },
  )
}

/** A Buffer has its own `slice` and `toString`, which code for web streams does not expect. */
function toPlain(chunk: Uint8Array): Uint8Array {
  if (!Buffer.isBuffer(chunk)) return chunk
  return new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.length)
}
