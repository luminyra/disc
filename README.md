<img align="right" src="https://images.luminyra.dev/luminyra/github/disc/logo-v5.webp" alt="An ochre radar sweep with a highlighted endpoint." width="96" height="96">

# disc

Discover service instances and publish endpoints while a service is ready. Snapshots feed gRPC resolvers and HTTP load balancers alike. The root package works with Go 1.27 and later.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/disc/cover-v4.webp" alt="A compass rose and a dotted path cross a paper map." width="640"></p>

```go
directory := disc.NewStatic(disc.Instance{
    Service: "inventory.v1.InventoryService",
    Addr:    "inventory-a:9090",
})
directory.Set("inventory.v1.InventoryService", disc.Instance{Addr: "inventory-b:9090"})
```

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/disc/demo-v4.webp"><img src="https://images.luminyra.dev/luminyra/github/disc/demo-v4.webp" alt="When node B withdraws its registration, the watcher gets a new snapshot containing only node A." width="760"></a></p>

A `Discoverer.Watch` callback receives the complete instance list, including an initial snapshot and an empty list when the last instance disappears. It must return promptly. Temporary backend failures preserve the last known list.

An `Instance` has an `Addr`, the host:port a client dials, whether it serves gRPC, HTTP or plain TCP; backends that know the protocol, such as a Kubernetes port's `appProtocol`, record it in `Meta` under `disc.MetaProtocol`. `Weight` is the instance's relative share of traffic (zero means unset; `EffectiveWeight` returns 1 for it) and `Zone` its locality, for balancers that prefer nearby endpoints. `Instance.Equal` compares every field, for consumers that diff snapshots.

| Backend | Weight | Zone |
| --- | --- | --- |
| `Static` | as given to `NewStatic` or `Set` | as given |
| `DNS` | SRV record weight | none |
| `consul` | the service's passing weight | service metadata, then node metadata, under `Config.ZoneMeta` (default `zone`) |
| `k8s` | none | the endpoint's `zone` |

For Kubernetes headless Services, use `NewDNS` with a `Host` mapping from the service name to the Kubernetes DNS name, or the `k8s` backend below, which also sees readiness and zones. A/AAAA mode supplies port 9090 by default. SRV mode uses the ports and weights published in DNS for `_<SRVName>._tcp`, where `SRVName` is the Kubernetes port name, `grpc` by default. A name without records publishes an empty list. Persistent lookup failures are logged at Warn.

## Feed an HTTP load balancer

`Follow` keeps a watch running: when `Watch` returns before the context ends, it waits a backoff delay (at most 30 seconds unless `FollowConfig.Retry.MaxDelay` says otherwise), logs the failure at Warn, calls `FollowConfig.OnError` and watches again. The first snapshot after a restart is skipped when it equals the last one delivered, so the pool is rebuilt only on real changes. Swap each snapshot in atomically and the request path never takes a lock:

```go
var pool atomic.Pointer[[]disc.Instance]
go disc.Follow(ctx, discoverer, "catalog", disc.FollowConfig{}, func(instances []disc.Instance) {
	pool.Store(&instances) // the callback owns the slice
})
```

`Snapshots` returns the same stream as an iterator. The loop body runs in the watch's goroutine, so it must return promptly; `break` stops the watch.

```go
for instances := range disc.Snapshots(ctx, discoverer, "catalog", disc.FollowConfig{}) {
	balancer.Update(instances)
}
```

### Call a service by name over HTTP

`NewDialer` follows one service and connects each new connection to the next
instance, skipping those that refuse and, while others remain to be tried,
those that do not answer within a second or their share of the deadline. Give its `DialContext` to an
`http.Transport` and request `https://<service>/...`: TLS verifies the server
by the service name while the connection goes to an instance's address.
`Target` reads the `disc:///<service>` form that configurations use for
gRPC too.

```go
dialer := disc.NewDialer(discoverer, "coffer", disc.FollowConfig{})
defer dialer.Close()
transport := &http.Transport{DialContext: dialer.DialContext, TLSClientConfig: tlsConfig}
res, err := (&http.Client{Transport: transport}).Get("https://coffer/v1/credentials/" + id)
```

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

`AnnouncerConfig`, `DNSConfig`, `consul.Config` and `k8s.Config` carry `toml`, `json`, `env`, `default`, `secret` and `usage` tags for github.com/luminyra/conf, and each has a `Validate` method that names the offending key. Fields that hold functions, clients, resolvers or loggers are set in code. Nested under `env:"DNS"`, `DNSConfig` reads `DNS_PORT`, `DNS_SRV`, `DNS_SRV_NAME` and `DNS_INTERVAL`. Nested under `env:"CONSUL"`, `consul.Config` reads `CONSUL_ADDR`, `CONSUL_TOKEN` (secret), `CONSUL_DATACENTER`, `CONSUL_TTL`, `CONSUL_DEREGISTER_AFTER`, `CONSUL_WAIT_TIME` and `CONSUL_ZONE_META`, with the same `addr` and `token` keys as `conf/consul.KVConfig`. Nested under `env:"K8S"`, `k8s.Config` reads `K8S_HOST`, `K8S_NAMESPACE`, `K8S_PORT`, `K8S_TOKEN_FILE`, `K8S_CA_FILE` and `K8S_WATCH_TIMEOUT`.

## Registry backends

- `github.com/luminyra/disc/consul` uses the Consul agent HTTP API. Registration installs a passing TTL check, renews it every third of its TTL, and expires the lease after a full TTL without a successful renewal; a set `Weight` becomes the passing weight and a set `Zone` is written to the service metadata under `ZoneMeta`. Discovery uses blocking health queries of `WaitTime` (five minutes by default, shortened to fit a `Client.Timeout`), each with a deadline just past the wait, and logs persistent failures at Warn. Requests do not follow redirects, so the ACL token stays with the agent, and agent errors include the reason Consul gives.
- `github.com/luminyra/disc/k8s` watches the EndpointSlices of a Kubernetes Service through the API server, with the standard library only (no client-go). It is a discoverer; Kubernetes itself registers Pods.

The Consul module requires `coll` v0.1.0.

### Join Consul from a service's configuration

`consul.ServiceConfig` is the section a service nests under `[discovery]`: `enabled`, the agent under `consul`, the `name` to register and the `address` the other services dial. `consul.Join` turns it into the discoverer for `disc:///name` targets and an `Announcer` for the service itself. A disabled section returns neither, and an empty `address` only discovers:

```toml
[discovery]
enabled = true
address = "bell:9090" # the gRPC listener, as the other services reach it
consul = { addr = "http://consul:8500" }
```

```go
d, announcer, err := consul.Join(cfg.Discovery, "bell", nil, logger)
// d resolves disc:///ward in rpc.ClientOptions.Discoverer.
if announcer != nil {
	app.Add(srv.Serve("announce", announcer)) // last, so withdrawal comes first
}
```

## Discover from Kubernetes EndpointSlices

When a watch closes normally, the next watch starts at least 100 ms after the previous one began.

Inside a pod, the zero `k8s.Config` finds the API server from `KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT`, and reads the namespace, token and CA bundle that Kubernetes mounts for the pod's service account. `Port` names the Service port to dial; it can be left empty for a single-port Service. `Name` maps a discovered name, such as a protobuf service name, to the Kubernetes Service name.

```go
discoverer, err := k8s.New(k8s.Config{
	Port: "grpc",
	// orders.v1.OrderService is served by the Service named orders.
	Name: func(service string) string { name, _, _ := strings.Cut(service, "."); return name },
})
conn, err := rpc.Dial("disc:///orders.v1.OrderService", rpc.ClientOptions{Discoverer: discoverer})
```

The service account needs `list` and `watch` on `endpointslices` in the `discovery.k8s.io` group:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: endpointslice-reader}
rules:
  - apiGroups: [discovery.k8s.io]
    resources: [endpointslices]
    verbs: [list, watch]
```

Each instance has the endpoint's first address and the selected port as `Addr` and `ID`, the endpoint's `zone` as `Zone`, and in `Meta` the port's `appProtocol` (`disc.MetaProtocol`), the Pod (`k8s.MetaPod`), the node (`k8s.MetaNode`) and the topology-aware routing hints (`k8s.MetaZoneHints`, comma-separated). Outside a cluster, set `Host`, for example to `http://127.0.0.1:8001` behind `kubectl proxy`; a missing service account token then means no `Authorization` header.

### How it works

`Watch` lists the slices labelled `kubernetes.io/service-name=<name>`, publishes their endpoints, and opens a watch from the list's `resourceVersion` with bookmarks enabled. Each `ADDED`, `MODIFIED` or `DELETED` event updates the slice set and publishes the result when it changed; a `BOOKMARK` only advances the resource version. When the server ends a watch after `WatchTimeout` (five minutes), `Watch` reopens it from the last version seen. When the version has expired, as a `410 Gone` response or an `ERROR` event with code 410, it lists again: at once the first time, and after a backoff of up to five seconds when the version of the new list is reported as expired too. Each watch request has a deadline two seconds past `WatchTimeout`, so a half-open connection does not stall discovery.

An endpoint counts when its `ready` condition is true or unset. While no endpoint is ready, the ones that are `terminating` but still `serving` are published instead, as kube-proxy does, so that a rollout that briefly leaves no ready Pod does not empty the pool. An address that two slices list, as while a slice is replaced, appears once. Ports must be TCP.

The token file is read before every request, so a rotated projected token is used without a restart. Requests do not follow redirects, so the token stays with the API server. Transient failures keep the last snapshot and are retried with backoff up to five seconds; the first failure and every tenth are logged at Warn and the recovery at Info. A `400`, `401`, `403` or `404` answer, such as missing RBAC permissions, ends `Watch` with the server's message; `Follow` or the gRPC resolver retries it.

## API at a glance

| API | Purpose |
| --- | --- |
| `Instance{ID, Service, Addr, Weight, Zone, Meta}` | one endpoint; `Equal`, `EffectiveWeight` |
| `Discoverer.Watch(ctx, service, update)` | complete snapshots until ctx ends |
| `Follow(ctx, d, service, FollowConfig, update)` | Watch, restarted with backoff, without repeated snapshots |
| `Snapshots(ctx, d, service, FollowConfig) iter.Seq[[]Instance]` | Follow as a range loop |
| `NewDialer(d, service, FollowConfig)`, `Target(target)` | HTTP connections to a service by name |
| `NewStatic(...Instance)`, `Static.Set` | in-process directory |
| `NewDNS(DNSConfig)` | A/AAAA or SRV polling |
| `NewAnnouncer(Registrar, Instance, AnnouncerConfig)` | register while ready |
| `consul.New(consul.Config)` | Consul registrar and discoverer |
| `k8s.New(k8s.Config)` | Kubernetes EndpointSlice discoverer |

## Performance

Discovery work happens per change, never per request: a consumer swaps in a new snapshot and its request path reads it. Apple M4, Go 1.27.3:

| Benchmark | Time | Allocations |
| --- | --- | --- |
| `k8s.BenchmarkDecodeEvent`, one `MODIFIED` event for a full slice (100 endpoints) | 107 µs (164 MB/s) | 915 allocs, 61 KB |
| `k8s.BenchmarkInstances`, snapshot of three full slices (300 endpoints) | 54 µs | 910 allocs, 130 KB |

Run `make check` for the local checks and `make integration` to exercise registry backends in Docker.
