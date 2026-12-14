<img align="right" src="https://images.luminyra.dev/luminyra/github/disc/logo.webp" alt="A brass compass with a coral and teal needle." width="96" height="96">

# disc

Discover gRPC service instances and publish endpoints while a service is ready. The root package works with Go 1.27 and later.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/disc/cover.webp" alt="A compass rests on a map with a dotted route leading to a pin." width="640"></p>

```go
directory := disc.NewStatic(disc.Instance{
    Service: "inventory.v1.InventoryService",
    Addr:    "inventory-a:9090",
})
directory.Set("inventory.v1.InventoryService", disc.Instance{Addr: "inventory-b:9090"})
```

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/disc/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/disc/demo.webp" alt="A ready instance registers its address. A client watches the list of endpoints and picks one to connect to." width="760"></a></p>

A `Discoverer.Watch` callback receives the complete instance list, including an initial snapshot and an empty list when the last instance disappears. It must return promptly. Temporary backend failures preserve the last known list. For Kubernetes headless Services, use `NewDNS` with a `Host` mapping from the protobuf service name to the Kubernetes DNS name. A/AAAA mode supplies port 9090 by default. SRV mode uses the ports published in DNS. A name without records publishes an empty list. Persistent lookup failures are logged at Warn.

## Publish a ready endpoint

Pass a registrar to `NewAnnouncer` and add `srv.Serve("announce", announcer)` last in the app's startup order. Readiness registers the instance, and loss of readiness withdraws it before draining. A failed registration or lost lease is retried using the configured backoff, at most 30 seconds apart unless `Retry.MaxDelay` says otherwise. The instance address must name a reachable host; a wildcard such as `0.0.0.0:9090` is rejected at start. The standalone example runs this lifecycle against an in-process directory:

```sh
cd examples/announce
go run .
```

It prints the registered gRPC address followed by the withdrawn service name.

### Announce an address known only after start

A listener bound to `:0` learns its port when it starts, and one bound to all interfaces reports a wildcard host that no client can dial. Leave `Instance.Addr` empty and set `AnnouncerConfig.Addr` instead: it is called on the first `SetReady(true)`, after the endpoint has started, and its result is checked like a static address.

```go
endpoint := rpc.NewEndpoint(":0", rpc.Options{})
announcer := disc.NewAnnouncer(registry, disc.Instance{Service: "orders.v1.OrderService"}, disc.AnnouncerConfig{
	Addr: func() (string, error) {
		bound := endpoint.Addr()
		if bound == nil {
			return "", errors.New("gRPC endpoint has not started")
		}
		_, port, err := net.SplitHostPort(bound.String()) // [::]:43127
		return net.JoinHostPort(os.Getenv("POD_IP"), port), err
	},
})
app.Add(
	srv.Serve("grpc", endpoint),
	srv.Serve("announce", announcer), // last: withdrawn first
)
```

If `Addr` fails, the announcer logs the error and stays unready until the next `SetReady(true)`.

### Time to withdraw

`SetReady(false)` deregisters synchronously and returns within `AnnouncerConfig.Timeout`, five seconds by default, whether or not the registry answered. When the announcer runs under srv, give readiness withdrawal at least that long: set `srv.Config.WithdrawTimeout` to no less than the announcer's `Timeout`, or lower the `Timeout`. Otherwise srv stops waiting before the instance has left the registry and starts draining while clients may still be sent to it.

### Configuration

`AnnouncerConfig`, `DNSConfig` and `consul.Config` carry `yaml`, `json`, `env`, `default`, `secret` and `usage` tags for github.com/luminyra/conf, and each has a `Validate` method that names the offending key. Fields that hold functions, clients, resolvers or loggers are set in code. Nested under `env:"CONSUL"`, `consul.Config` reads `CONSUL_ADDR`, `CONSUL_TOKEN` (secret), `CONSUL_DATACENTER`, `CONSUL_TTL`, `CONSUL_DEREGISTER_AFTER` and `CONSUL_WAIT_TIME`, with the same `addr` and `token` keys as `conf/consul.KVConfig`.

## Registry backends

- `github.com/luminyra/disc/consul` uses the Consul agent HTTP API. Registration installs a passing TTL check, renews it every third of its TTL, and expires the lease after a full TTL without a successful renewal. Discovery uses blocking health queries of `WaitTime` (five minutes by default, shortened to fit a `Client.Timeout`), each with a deadline just past the wait, and logs persistent failures at Warn. Requests do not follow redirects, so the ACL token stays with the agent, and agent errors include the reason Consul gives.

The Consul module requires `coll` v0.1.0.

Run `make check` for the local checks and `make integration` to exercise registry backends in Docker.
