# Runtime checklist

wayux is a TypeScript backend framework for starting as a monolith and splitting into microservices without rewriting. It supports typed routes, errors, and client, events on Redis Streams, and OpenAPI across Node, Bun, Deno, and Workers. Use this checklist when you move between runtimes.

## Pick one runtime first

- Get the smallest service running on one runtime before testing the others.
- Note the runtime and version in your test results, because fetch, timers, and environment access differ.
- Keep secrets in environment variables or the platform secret store, never in route code.

## Check the typed surface

1. Call one route through the typed client and confirm the response shape matches the schema.
2. Send invalid input and confirm the typed error is returned instead of an unhandled exception.
3. Regenerate or review the OpenAPI output after changing a route.

## Check events

- If you use Redis Streams, confirm the consumer can restart without losing or replaying work unexpectedly.
- Make event handlers idempotent where the same event could be delivered twice.
- Log the event name and an identifier, not the full payload, when payloads may contain private data.

## Before splitting a service

Confirm the boundary is a real domain boundary, the client contract is stable, and you can run the split service locally with the same tests.
