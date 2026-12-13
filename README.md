# disc

Discover gRPC service instances and publish endpoints while a service is ready. The root package works with Go 1.27 and later.

```go
directory := disc.NewStatic(disc.Instance{
    Service: "inventory.v1.InventoryService",
    Addr:    "inventory-a:9090",
})
directory.Set("inventory.v1.InventoryService", disc.Instance{Addr: "inventory-b:9090"})
```

A `Discoverer.Watch` callback receives the complete instance list, including an initial snapshot and an empty list when the last instance disappears. It must return promptly. Temporary backend failures preserve the last known list. For Kubernetes headless Services, use `NewDNS` with a `Host` mapping from the protobuf service name to the Kubernetes DNS name. A/AAAA mode supplies port 9090 by default. SRV mode uses the ports published in DNS. A name without records publishes an empty list. Persistent lookup failures are logged at Warn.

## Publish a ready endpoint

Pass a registrar to `NewAnnouncer` and add `srv.Serve("announce", announcer)` last in the app's startup order. Readiness registers the instance, and loss of readiness withdraws it before draining. A failed registration or lost lease is retried using the configured backoff, at most 30 seconds apart unless `Retry.MaxDelay` says otherwise. The standalone example runs this lifecycle against an in-process directory:

```sh
cd examples/announce
go run .
```

It prints the registered gRPC address followed by the withdrawn service name.

### Configuration

`AnnouncerConfig`, `DNSConfig` and `consul.Config` carry `yaml`, `json`, `env`, `default`, `secret` and `usage` tags for github.com/luminyra/conf, and each has a `Validate` method that names the offending key. Fields that hold functions, clients, resolvers or loggers are set in code. Nested under `env:"CONSUL"`, `consul.Config` reads `CONSUL_ADDR`, `CONSUL_TOKEN` (secret), `CONSUL_DATACENTER`, `CONSUL_TTL`, `CONSUL_DEREGISTER_AFTER` and `CONSUL_WAIT_TIME`, with the same `addr` and `token` keys as `conf/consul.KVConfig`.

## Registry backends

- `github.com/luminyra/disc/consul` uses the Consul agent HTTP API. Registration installs a passing TTL check, renews it every third of its TTL, and expires the lease after a full TTL without a successful renewal. Discovery uses blocking health queries of `WaitTime` (five minutes by default, shortened to fit a `Client.Timeout`), each with a deadline just past the wait, and logs persistent failures at Warn. Requests do not follow redirects, so the ACL token stays with the agent, and agent errors include the reason Consul gives.

The Consul module requires `coll` v0.1.0.

Run `make check` for the local checks and `make integration` to exercise registry backends in Docker.
