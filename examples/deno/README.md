# Deno example

A small wayux app running on Deno 2. The import map in `deno.json` gets `wayux` from npm, so there is nothing to install first.

## Run

From this folder:

```sh
deno task start
```

That runs `deno run --allow-net --allow-env main.ts`. The app needs `--allow-env` because it reads its ports from the environment, and `serve` reads a variable when it starts.

The app listens on port 8000 and the admin port is 9090. Set `PORT` and `ADMIN_PORT` to change them.

```sh
curl localhost:8000/hello/world
curl -X POST localhost:8000/hello -H 'content-type: application/json' -d '{"name":"mali"}'
curl localhost:9090/livez
curl localhost:9090/readyz
```

## Check the types

```sh
deno task check                   # runs deno check main.ts
```
