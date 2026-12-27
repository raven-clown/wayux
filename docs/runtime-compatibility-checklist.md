# Runtime compatibility checklist

Wayux targets Node, Bun, Deno, and Workers with typed routes, typed errors, a typed client, Redis Streams events, and OpenAPI support. Use this checklist when a change touches runtime specific behaviour.

## For each runtime

- Start the example service and call one typed route.
- Trigger a typed error and confirm the client receives the expected shape.
- Check the generated OpenAPI document loads and matches the route.
- If events are involved, publish and consume one event through Redis Streams where that runtime supports it.
- Note any environment variable or permission the runtime needs.

## Watch for differences

- File system access, timers, and background work behave differently on Workers.
- Network APIs and test runners differ between Node, Bun, and Deno.
- A fix for one runtime should not add a dependency, since Wayux aims to stay dependency free.

## Reporting results

In the pull request, list the runtimes you tested, the versions used, and any runtime you could not test. Attach the failing command output for compatibility bugs.
