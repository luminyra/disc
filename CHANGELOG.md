# Changelog

## [Unreleased]

Planned version: v0.1.0.

### Changed

- The Consul backend maps health responses with `coll.Map`.
- Use `coll` and `fp` internally. The public API and behavior are unchanged.

### Added

- Service discovery and registration contracts, an in-process directory and DNS discovery.
- A readiness-driven announcer with registration renewal recovery and bounded withdrawal.
- A Consul registry submodule with registration, discovery and a Docker integration suite.
