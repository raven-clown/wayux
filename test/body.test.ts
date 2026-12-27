import assert from 'node:assert/strict'
import { connect } from 'node:net'
import { test } from 'node:test'
import { createApp, route, serve, t } from '../src/index.ts'
import { until } from './support/until.ts'

const ONE_MEGABYTE = 1_048_576
const JSON_HEADER = { 'content-type': 'application/json' }

async function start() {
  const seen: string[] = []
  const errors: unknown[] = []
  const save = route.post('/', { body: { text: t.string() } }, (c) => {
    seen.push(c.body.text)
    return c.body.text.length
  })
  const app = createApp({ routes: [save], onError: (error) => void errors.push(error) })
  const server = await serve(app, { port: 0, hostname: '127.0.0.1', signals: false })
  const post = (body: BodyInit, headers: Record<string, string> = JSON_HEADER) =>
    fetch(server.url, { method: 'POST', headers, body, duplex: 'half' } as RequestInit)
  // The server closes the connection early, so a client may see that before the answer.
  const isRefused = (body: BodyInit) =>
    post(body).then(
      (response) => response.status === 413,
      () => true,
    )
  return { server, post, isRefused, seen, errors }
}

/** Sends a POST that says its body has `length` bytes, then hangs up. */
const sendRaw = (port: number, length: number, body: string) =>
  new Promise<void>((resolve) => {
    const head = `POST / HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: ${length}`
    const socket = connect(port, '127.0.0.1', () => socket.end(`${head}\r\n\r\n${body}`))
    socket.resume()
    socket.on('error', () => {})
    socket.on('close', () => resolve())
  })

test('a body of exactly 1 MB is read, and one byte more gets a 413', async () => {
  const { server, post, isRefused, seen, errors } = await start()
  try {
    const text = 'x'.repeat(ONE_MEGABYTE - '{"text":""}'.length)
    const full = await post(JSON.stringify({ text }))
    assert.equal(full.status, 200)
    assert.equal(await full.json(), text.length)
    assert.ok(await isRefused(JSON.stringify({ text: `${text}x` })))
    assert.equal((await post('{"text":"a"}')).status, 200)
    assert.equal(seen.length, 2)
    assert.deepEqual(errors, [])
  } finally {
    await server.close()
  }
})

test('a body without a content-length is read in pieces, with the same limit', async () => {
  const { server, post, isRefused, seen } = await start()
  const inPieces = (...pieces: string[]) =>
    new ReadableStream({
      start(controller) {
        for (const piece of pieces) controller.enqueue(new TextEncoder().encode(piece))
        controller.close()
      },
    })
  try {
    assert.equal((await post(inPieces('{"te', 'xt":"', '\u0e2a\u0e27"}'))).status, 200)
    assert.deepEqual(seen, ['\u0e2a\u0e27'])
    const half = 'x'.repeat(ONE_MEGABYTE / 2 + 1)
    assert.ok(await isRefused(inPieces('{"text":"', half, half, '"}')))
    assert.equal((await post('{"text":"a"}')).status, 200)
    assert.equal(seen.length, 2)
  } finally {
    await server.close()
  }
})

test('a body that is cut short never reaches the handler', async () => {
  const { server, post, seen } = await start()
  try {
    // The part that came is valid JSON, so only the length tells that something is missing.
    await sendRaw(server.port, 50, '{"text":"half"}')
    assert.equal((await post('{"text":"next"}')).status, 200)
    assert.deepEqual(seen, ['next'])
  } finally {
    await server.close()
  }
})

test('a content-length that is too small ends the body there', async () => {
  const { server, seen } = await start()
  try {
    await sendRaw(server.port, 12, '{"text":"a"}{"text":"b"}')
    await until(() => seen.length > 0)
    assert.deepEqual(seen, ['a'])
  } finally {
    await server.close()
  }
})

test('broken text and the wrong type get a clear error', async () => {
  const { server, post, seen, errors } = await start()
  try {
    const invalid = new Uint8Array([...new TextEncoder().encode('{"text":"'), 0xff, 0x22, 0x7d])
    for (const body of [invalid, '{"text":', 'null null']) {
      const response = await post(body)
      assert.equal(response.status, 400)
      assert.equal((await response.json()).detail, 'The body is not valid JSON')
    }
    assert.equal((await post('{"text":"a"}', { 'content-type': 'text/plain' })).status, 415)
    assert.equal((await post('', JSON_HEADER)).status, 422)
    const type = { 'content-type': 'Application/JSON; charset=utf-8' }
    assert.equal((await post('{"text":"b"}', type)).status, 200)
    const form = new URLSearchParams('text=c&__proto__=x&constructor=y')
    assert.equal((await fetch(server.url, { method: 'POST', body: form })).status, 200)
    assert.deepEqual(seen, ['b', 'c'])
    assert.deepEqual(errors, [])
  } finally {
    await server.close()
  }
})
