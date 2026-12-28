import { createApp, defineModule, route, t } from 'wayux'

const hello = defineModule('hello', {
  routes: [
    route.get('/hello', { returns: { message: t.string() } }, () => ({ message: 'Hello' })),
    route.get('/hello/:name', { returns: { message: t.string() } }, (c) => ({
      message: `Hello, ${c.params.name}`,
    })),
    route.get('/health', { returns: { ok: t.boolean() } }, () => ({ ok: true })),
  ],
})

const app = createApp({ modules: [hello] })

// Workers calls the fetch handler of the default export, so there is no serve().
export default app
