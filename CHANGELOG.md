# Changelog

## [Unreleased]

## [0.6.1, consul 0.6.1, k8s 0.2.4] - 2026-12-29

Released as `v0.6.1`, `consul/v0.6.1`, `k8s/v0.2.4`.

### Dependencies

- [`disc`](https://github.com/luminyra/disc/compare/v0.6.0...v0.6.1) updates its Go module dependencies, including `resil v0.8.1`, `veto v0.4.1`.
- [`consul`](https://github.com/luminyra/disc/compare/consul/v0.6.0...consul/v0.6.1) updates its Go module dependencies, including `resil v0.8.1`, `veto v0.4.1`.
- [`k8s`](https://github.com/luminyra/disc/compare/k8s/v0.2.3...k8s/v0.2.4) updates its Go module dependencies, including `resil v0.8.1`, `veto v0.4.1`.

## [consul 0.6.0, k8s 0.2.3] - 2026-12-23

Released as `consul/v0.6.0`, `k8s/v0.2.3`.

### Fixed

- consul: `Watch` spaces queries that bring no newer index at least a second apart. An agent, or a proxy before it, that answers blocking queries at once, or without `X-Consul-Index`, was queried in a tight loop, about 18,000 times a second in a test. Changes still arrive at once.
- k8s: `Watch` backs off, up to five seconds, when the version of a new list is reported as expired again, instead of listing in a tight loop, and when the API server opens a watch and then reports an error in it. One expired version still lists again at once. The recovery is logged when a watch has brought an event or ended normally.

### Changed

- consul and k8s require disc v0.6.0.

## [0.6.0] - 2026-12-23

Released as `v0.6.0`.

### Fixed

- `Dialer.DialContext` gives one instance at most a second, or its share of the time until the deadline, while others remain to be tried. An instance whose machine was gone, and so did not even refuse, used up the whole time: with two instances, every second new connection failed after the timeout although the other instance was healthy. A connection that takes longer than a second to open now moves on to the next instance; the last one still gets all the time left.

### Changed

- The `Validate` methods of `AnnouncerConfig`, `DNSConfig`, `consul.Config`, `consul.ServiceConfig` and `k8s.Config` return veto errors instead of three copies of a private type. conf reports the same fields; a negative duration now reads "must be at least 0s", and a bad URL says what is accepted. The modules require veto, which uses only the standard library.

## [0.5.2, consul 0.5.2, k8s 0.2.2] - 2026-12-20

Released as `v0.5.2`, `consul/v0.5.2`, `k8s/v0.2.2`.

### Fixed

- k8s: `New` fails when `KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT` do not form a valid API server URL, instead of keeping an empty host that failed every request.
- consul: `New` returns the error of an invalid agent URL instead of discarding it.

### Changed

- `Dialer.Dial` documents that it must be set before the first `DialContext` and not changed afterwards.
- Tests wait for the dialer's snapshots instead of sleeping a fixed time, and use `synctest.Sleep`.

## [0.5.1, consul 0.5.1, k8s 0.2.1] - 2026-12-18

Released as `v0.5.1`, `consul/v0.5.1`, `k8s/v0.2.1`.

### Changed

- `Follow`, `DNS`, `Announcer`, consul and k8s wait between attempts with `resil.Retry.Wait` and `resil.Sleep` from resil v0.7.0, which release their timer as soon as the context ends.

## [0.5.0] - 2026-12-16

Released as `v0.5.0`.

### Added

- `NewDialer` connects HTTP clients to the instances of a service in turn, so `https://<service>/` reaches it by name; `Target` reads `disc:///<service>`.

## [consul 0.5.0] - 2026-12-16

Released as `consul/v0.5.0`.

### Added

- consul: `ServiceConfig` and `Join`, which turn a service's `[discovery]` section into the discoverer of its `disc:///` targets and an `Announcer` that registers it while it is ready.

## [consul 0.4.0] - 2026-12-16

Released as `consul/v0.4.0`.

### Changed

- consul: `Config` carries `toml` tags instead of `yaml` tags; requires disc v0.4.0.

## [k8s 0.2.0] - 2026-12-16

Released as `k8s/v0.2.0`.

### Changed

- k8s: `Config` carries `toml` tags instead of `yaml` tags; requires disc v0.4.0.

## [0.4.0] - 2026-12-16

Released as `v0.4.0`.

### Changed

- `AnnouncerConfig` and `DNSConfig` carry `toml` tags instead of `yaml` tags, so services load them from TOML files with `github.com/luminyra/codec/toml` and `conf`.

## [consul 0.3.1, k8s 0.1.1] - 2026-12-15

Released as `consul/v0.3.1`, `k8s/v0.1.1`.

- Pace Kubernetes watches after early EOF and refresh the Consul example.

## [0.3.1] - 2026-12-15

Released as `v0.3.1`.

- Pace Kubernetes watch reconnections after a successful but short-lived stream.

## [0.3.0] - 2026-12-14

Released as `v0.3.0`, `consul/v0.3.0` and `k8s/v0.1.0`.

### Added

- `Instance.Weight` (relative share of traffic; zero means unset, which `Instance.EffectiveWeight` reports as 1) and `Instance.Zone` (locality). `Static` publishes them as given, `DNS` sets `Weight` from SRV records, and the consul and k8s backends fill them as described below.
- `Instance.Equal` compares every field, including `Weight`, `Zone` and `Meta`. `Static.Set`, `DNS` and consul use it to suppress unchanged snapshots, so a change of weight or zone alone is now published.
- `MetaProtocol`, the `Meta` key under which a backend records the application protocol of `Addr`, such as a Kubernetes port's `appProtocol`.
- `Follow(ctx, d, service, FollowConfig, update)` keeps a `Discoverer.Watch` running for consumers other than the gRPC resolver, such as an HTTP load balancer: it restarts a watch that returns before ctx ends after a `resil.Retry` backoff (30 seconds at most by default), logs the failure at Warn, calls `FollowConfig.OnError`, and skips the first snapshot after a restart when it equals the last one delivered. `Snapshots(ctx, d, service, FollowConfig) iter.Seq[[]Instance]` offers the same stream as a range loop.
- `DNSConfig.SRVName` (`srv_name`, `DNS_SRV_NAME`) sets the service label of SRV queries, such as `http` for `_http._tcp` records of a Kubernetes port named http. The default stays `grpc`.
- consul: `Register` publishes a set `Instance.Weight` as the service's passing weight and a set `Instance.Zone` in its metadata under the new `Config.ZoneMeta` (`zone_meta`, `CONSUL_ZONE_META`, default `zone`). `Watch` sets `Weight` from the passing weight and `Zone` from the service metadata, then the node metadata, under that key.
- k8s: a new `github.com/luminyra/disc/k8s` module discovers the endpoints of a Kubernetes Service from its `discovery.k8s.io/v1` EndpointSlices, with the standard library only. `New(Config)` uses the in-cluster address, namespace, CA bundle and service account token by default; the token is re-read before every request. `Watch` lists and then watches the slices labelled `kubernetes.io/service-name`, resumes from the last resource version including bookmarks, lists again on `410 Gone`, publishes ready endpoints (or serving terminating ones while none is ready), selects the port by `Config.Port`, and sets `Zone`, `MetaProtocol`, `MetaPod`, `MetaNode` and `MetaZoneHints`.

### Changed

- **Behavior change:** the `Announcer`'s default instance ID ends with the process ID, `<service>-<hostname>-<port>-<pid>`, so two processes on one host and port, such as the generations of a srv binary upgrade, register separately and the old one withdrawing no longer removes the new one. A restarted process registers under a new ID; Consul removes the old one after `deregister_after`.
- **The documentation no longer ties `Instance.Addr` to gRPC**: it is the host:port a client dials, whatever the protocol, and `Instance.Service` may be any discovery name, such as a Kubernetes Service name. The zone moves from a `Meta` convention to `Instance.Zone`; consul keeps it in `Meta` too.
- `DNS` keeps the largest weight when an SRV target is listed more than once.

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
