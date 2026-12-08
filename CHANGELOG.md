# Changelog

All notable changes. Versions follow [semantic versioning](https://semver.org);
until 1.0, a minor release may change the flags.

## Unreleased

### Added

- The tracker: every header checked (work, the difficulty rule above height
  504,031 on mainnet and 1,188,697 on the test network, a checkpoint, the
  two-hour rule), the chain with the most work kept, a reorganization as an
  event, headers on disk checked again at every start.
- Sources `bulk` (static header files) and `chaintracks` (the chaintracks v2
  routes, with the tip stream).
- The routes: native `/v1`, chaintracks v2 with its event streams and binary
  routes, and the legacy chaintracks routes; `404` kept apart from `503`.
- The daemon: profiles `main`, `test` and a private chain from a file; a
  TCP address and a Unix socket; CORS on request; metrics.
