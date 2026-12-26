# Frequently asked questions

## What is wayux for?

wayux is a TypeScript backend framework for teams that want to start with one deployable service and split parts of it into separate services later, without rewriting the routes, errors or client calls. It has no runtime dependencies.

## Which runtimes can I use?

The README lists Node, Bun, Deno and Workers as supported runtimes. Check the installation and runtime guidance in the README and docs directory before choosing one for production, since platform limits still apply.

## How do I start a new project?

Install the package, then follow the quick start in the README:

```bash
npm install wayux
```

The examples directory is a good next step once the first service is running.

## When should I split a service?

Start with one service while the team and traffic are small. Split a part out when it needs independent scaling, a different release cycle, or a clear ownership boundary. Keeping the split deliberate avoids paying the cost of distributed systems before it is needed.

## Where do events fit in?

wayux uses events on Redis Streams for communication between parts of a system. Check the docs for the current event setup and delivery behaviour before relying on it for work that must not be lost.

## Where should I ask for help?

See SUPPORT.md for the support channels and the details to include in a report. For security vulnerabilities, follow SECURITY.md instead of opening a public issue.
