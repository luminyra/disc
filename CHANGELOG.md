# Changelog

## [Unreleased]

### Changed

- `AnnouncerConfig.Retry` with a zero `MaxDelay` now waits at most 30 seconds between registration attempts. The uncapped exponential backoff could leave a healthy instance unregistered for most of an hour after a long registry outage.
- `DNS.Watch` treats a lookup that finds no records (`*net.DNSError` with `IsNotFound`) as an empty list and publishes it, instead of keeping the last snapshot. A headless Service scaled to zero no longer leaves clients dialing addresses that are gone.

## [0.1.0] - 2026-12-09

Released as `v0.1.0` and `consul/v0.1.0`.

### Added

- Service discovery and registration contracts, an in-process directory and DNS discovery.
- A readiness-driven announcer with registration renewal recovery and bounded withdrawal.
- A Consul registry submodule with registration, discovery and a Docker integration suite.
