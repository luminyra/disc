// Package disc discovers service instances and registers ready endpoints.
// Discoverers publish complete snapshots that gRPC resolvers and HTTP load
// balancers consume alike; Follow and Snapshots restart a watch after errors.
// Announcer ties a registration to the lifecycle of a service without
// importing its lifecycle or transport package.
package disc

import (
	"context"
	"maps"
	"slices"
)

// Instance describes one endpoint of a service.
type Instance struct {
	// ID identifies the instance within its service.
	ID string
	// Service is the name the instance is discovered by, such as a fully
	// qualified protobuf service name or a Kubernetes Service name.
	Service string
	// Addr is the host:port a client dials: a gRPC server, an HTTP server
	// behind a proxy, or any other TCP endpoint. Which protocol it speaks
	// is a property of the service; backends that know it, such as a
	// Kubernetes port's appProtocol, record it in Meta under MetaProtocol.
	Addr string
	// Weight is the instance's relative share of traffic among its
	// service's instances. Zero means the backend supplied none, and
	// balancers should treat it as 1; Instance.EffectiveWeight does.
	Weight uint32
	// Zone is the locality of the instance, such as a cloud availability
	// zone, for balancers that prefer nearby endpoints. Empty when unknown.
	Zone string
	// Meta holds optional attributes such as version and http_addr.
	Meta map[string]string
}

// MetaProtocol is the Meta key under which a backend records the
// application protocol of Addr when it knows it, such as "http", "h2c",
// "grpc" or "kubernetes.io/h2c".
const MetaProtocol = "protocol"

// EffectiveWeight returns Weight, or 1 when Weight is zero.
func (i Instance) EffectiveWeight() uint32 {
	return max(i.Weight, 1)
}

// Equal reports whether i and j describe the same endpoint with the same
// attributes, comparing every field including Meta.
func (i Instance) Equal(j Instance) bool {
	return i.ID == j.ID && i.Service == j.Service && i.Addr == j.Addr && i.Weight == j.Weight &&
		i.Zone == j.Zone && maps.Equal(i.Meta, j.Meta)
}

// Registrar makes service instances visible to discoverers.
type Registrar interface {
	// Register establishes a registration and starts any required renewals.
	// The context bounds establishment, not the registration's lifetime.
	Register(ctx context.Context, inst Instance) (Registration, error)
}

// Registration represents an established service registration.
type Registration interface {
	// Deregister removes the instance and stops renewals. It is idempotent.
	Deregister(ctx context.Context) error
	// Done closes when the registration becomes permanently invalid.
	Done() <-chan struct{}
	// Err reports the cause after Done closes.
	Err() error
}

// Discoverer watches the set of available instances of a service.
type Discoverer interface {
	// Watch serially delivers an initial snapshot and subsequent changes.
	// Each snapshot is the complete list, owned by the callback, which must
	// return promptly. Temporary errors preserve the last snapshot.
	// Cancellation returns ctx.Err(); any other return is a failure that
	// Follow retries.
	Watch(ctx context.Context, service string, update func([]Instance)) error
}

func cloneInstances(instances []Instance) []Instance {
	instances = slices.Clone(instances)
	for i := range instances {
		instances[i].Meta = maps.Clone(instances[i].Meta)
	}
	return instances
}
