# Release checklist

Use this checklist before publishing a Wayux release.

## Before tagging

- [ ] Confirm the version in `package.json` matches the intended release.
- [ ] Add the release notes to `CHANGELOG.md`.
- [ ] Run the test suite and fix any failures.
- [ ] Run the benchmarks that cover changed routing or runtime code.
- [ ] Build the package and run at least one example from `examples`.
- [ ] Check monolith and microservice examples against any API changes.

## After publishing

- [ ] Confirm the package installs cleanly in a fresh TypeScript project.
- [ ] Verify the published documentation links to the current release.
- [ ] Publish release notes covering breaking changes and migration steps.
