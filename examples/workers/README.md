# Cloudflare Workers example

A small wayux app on Cloudflare Workers. `src/index.ts` exports the app, and Workers calls it for every request.

## Run it on your computer

From this folder:

```sh
npm install
npx wrangler dev
```

Then, in another terminal:

```sh
curl localhost:8787/hello
curl localhost:8787/hello/mali
node client.ts                    # the same call with the typed client
```

Node 22.18 or newer runs the `.ts` file as it is. On Node 22.6 to 22.17, add `--experimental-strip-types`. Set `API_URL` to call another address, such as the deployed one.

Wrangler warns about packages such as `node:stream`. That is fine here: only `serve` needs them, and this app does not call it.

## Deploy

Log in to Cloudflare once, then deploy from this folder:

```sh
npx wrangler login
npx wrangler deploy
```

Wrangler prints the `workers.dev` address of the app.

## What does not work on Workers yet

- `serve`. Export the app instead, as `src/index.ts` does.
- The admin port, with `/livez`, `/readyz` and `/metrics`. It is a part of `serve`. This app has its own `/health` route.
