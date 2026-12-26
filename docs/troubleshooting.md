# Troubleshooting

## The app does not start

- Check your runtime version against `VERSIONS.md` in this folder.
- Run `npm install` if the `wayux` package cannot be found.
- Check that the port you pass to `serve()` is free.

## A route returns 404

- Confirm the module that owns the route is included in your app.
- Check the path and method in the route definition against the request you sent.
- In split mode, check that the service that owns the route is running and reachable at its configured URL.

## A request returns 400

Validation runs before your handler. Compare the request body, params and query against the schema on the route, including field types and required fields.

## Events do not arrive

- In monolith mode events stay in process, so check the handler is registered before the event is published.
- In split mode check Redis is reachable and that publisher and consumer use the same stream name.
- Delivery is at least once, so handlers must tolerate seeing the same event twice. Use the event ID to skip work already done.

## Still stuck

See `../SUPPORT.md` for what to include in an issue.
