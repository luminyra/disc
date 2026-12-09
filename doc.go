// Package disc discovers gRPC service instances and registers ready endpoints.
// Discoverers publish complete snapshots. Announcer ties a registration to the
// lifecycle of a service without importing its lifecycle or transport package.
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
	// Service is the fully qualified protobuf service name.
	Service string
	// Addr is the gRPC host:port.
	Addr string
	// Meta holds optional attributes such as version, zone and http_addr.
	Meta map[string]string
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
	// The callback must return promptly. Temporary errors preserve the last
	// snapshot. Cancellation returns ctx.Err().
	Watch(ctx context.Context, service string, update func([]Instance)) error
}

func cloneInstances(instances []Instance) []Instance {
	instances = slices.Clone(instances)
	for i := range instances {
		instances[i].Meta = maps.Clone(instances[i].Meta)
	}
	return instances
}
