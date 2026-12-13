# Changelog

## [Unreleased]

## [0.2.0] - 2026-12-14

Released as `v0.2.0` and `consul/v0.2.0`.

### Added

- `AnnouncerConfig.Addr func() (string, error)` supplies the address on the first `SetReady(true)` instead of at construction, for a listener bound to port 0 or to all interfaces. It is exclusive with `Instance.Addr` (`Start` reports an error when both are set), its result is checked like a static address, including the wildcard check, and a failure is logged at Error and leaves the announcer unready until the next `SetReady(true)`.
- `AnnouncerConfig`, `DNSConfig` and `consul.Config` have `yaml`, `json`, `env`, `default`, `secret` and `usage` tags for github.com/luminyra/conf and a `Validate` method whose errors name the key, such as `ttl`. Keys: `AnnouncerConfig` `timeout`; `DNSConfig` `port`, `srv`, `interval`; `consul.Config` `addr`, `token` (secret), `datacenter`, `ttl`, `deregister_after`, `wait_time`. Functions, clients, resolvers, loggers and `Retry` are tagged `yaml:"-" json:"-"` and set in code.
- The documentation of `AnnouncerConfig.Timeout` and `SetReady` states that a withdrawing `SetReady(false)` returns within `Timeout`; under srv, `WithdrawTimeout` should be at least that long.
- `consul.Config.WaitTime` sets the wait of blocking discovery queries. The default stays five minutes, shortened to fit within `Client.Timeout` when that is set; `New` rejects a `WaitTime` that a set `Client.Timeout` cannot hold, or a timeout too short for any blocking query.

### Changed

- `AnnouncerConfig.Retry` with a zero `MaxDelay` now waits at most 30 seconds between registration attempts. The uncapped exponential backoff could leave a healthy instance unregistered for most of an hour after a long registry outage.
- `Announcer.Start` rejects an address whose host is a wildcard such as `0.0.0.0` or `::`, which would register an unreachable instance.
- `DNS.Watch` treats a lookup that finds no records (`*net.DNSError` with `IsNotFound`) as an empty list and publishes it, instead of keeping the last snapshot. A headless Service scaled to zero no longer leaves clients dialing addresses that are gone.
- Discovery failures are visible: `DNS.Watch` and `consul.Watch` log the first failed lookup and every tenth consecutive one at Warn instead of Debug, and the recovery at Info.
- consul: requests no longer follow redirects, so the `X-Consul-Token` header is never forwarded to another host; a redirect is reported as an agent error. `New` uses a copy of `Config.Client` and leaves the caller's client unchanged.
- consul: `New` validates with `Config.Validate`, so its errors now name the key, such as `consul: addr: invalid agent URL` instead of `consul: invalid agent URL`.
- consul: errors for non-2xx agent responses include up to 512 bytes of the response body, such as `consul: agent returned HTTP 403: Permission denied: ...`.

### Fixed

- consul: each blocking discovery query has a deadline of `WaitTime` plus the agent's jitter (up to `WaitTime/16`) and two seconds, so a half-open connection no longer stalls discovery when `Client.Timeout` is unset. And a `Client` with a 10-second `Timeout` no longer turns every query into a timeout followed by backoff.
- consul: when a registration request fails without an answer from the agent, for example because its context ended, `Register` deregisters the instance on a best-effort basis within two seconds, so an instance the agent did register does not stay passing until its TTL expires.

## [0.1.0] - 2026-12-09

Released as `v0.1.0` and `consul/v0.1.0`.

### Added

- Service discovery and registration contracts, an in-process directory and DNS discovery.
- A readiness-driven announcer with registration renewal recovery and bounded withdrawal.
- A Consul registry submodule with registration, discovery and a Docker integration suite.
