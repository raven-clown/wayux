# Production readiness

Wayux is experimental and its public API can change. This checklist helps a team decide whether a service is ready for production traffic and what to watch during the first release.

## Before release

- Pin the Wayux version and record the runtime version used in production.
- Review the changelog for changes to routes, errors, events and configuration.
- Confirm that admin endpoints are disabled or protected by your normal access controls.
- Set request size, timeout and rate limits at the edge or in the service, as appropriate for your deployment.
- Check that secrets are supplied by the deployment platform and do not appear in logs.
- Test graceful shutdown with a request in progress and with event consumers connected.
- If events cross a network, test broker loss, reconnect behaviour and duplicate delivery handling.

## Release checks

Deploy to a small share of traffic first. Watch error rates by route, response time, event lag, memory use and restart count. Keep the previous version ready to restore, and make sure database or queue changes made by the new version do not block a rollback.

## After release

Record any behaviour that differed from the documentation. Small, reproducible examples are especially useful while the API is still changing, because they help maintainers tell a framework bug from a deployment problem.
