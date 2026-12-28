import { createApp, defineModule, route, serve, t } from 'wayux'

const hello = defineModule('hello', {
  routes: [
    route.get('/hello/:name', { returns: { message: t.string() } }, (c) => ({
      message: `Hello, ${c.params.name}`,
    })),
    route.post('/hello', { body: { name: t.string() }, returns: { message: t.string() } }, (c) => ({
      message: `Hello, ${c.body.name}`,
    })),
    route.get('/health', { returns: { ok: t.boolean() } }, () => ({ ok: true })),
  ],
})

const app = createApp({ modules: [hello] })

const running = await serve(app, {
  port: Number(process.env.PORT ?? 8000),
  admin: Number(process.env.ADMIN_PORT ?? 9090),
})
console.log(`wayux on Deno at ${running.url}`)
