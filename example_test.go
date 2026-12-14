package disc_test

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/luminyra/disc"
)

func ExampleStatic() {
	const service = "inventory.v1.InventoryService"
	directory := disc.NewStatic(disc.Instance{Service: service, Addr: "inventory-a:9090"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	directory.Watch(ctx, service, func(instances []disc.Instance) {
		fmt.Println(instances[0].Addr)
		if instances[0].Addr == "inventory-a:9090" {
			directory.Set(service, disc.Instance{Addr: "inventory-b:9090"})
			return
		}
		cancel()
	})
	// Output:
	// inventory-a:9090
	// inventory-b:9090
}

// An HTTP load balancer swaps in each snapshot, keeping the request path
// free of locks. Follow restarts the watch after a backend error.
func ExampleFollow() {
	const service = "catalog"
	directory := disc.NewStatic(
		disc.Instance{ID: "a", Service: service, Addr: "10.0.0.1:8080", Weight: 3, Zone: "west"},
		disc.Instance{ID: "b", Service: service, Addr: "10.0.0.2:8080", Zone: "east"},
	)
	var pool atomic.Pointer[[]disc.Instance]
	ctx, cancel := context.WithCancel(context.Background())
	disc.Follow(ctx, directory, service, disc.FollowConfig{}, func(instances []disc.Instance) {
		pool.Store(&instances)
		cancel()
	})
	for _, inst := range *pool.Load() {
		fmt.Println(inst.Addr, inst.EffectiveWeight(), inst.Zone)
	}
	// Output:
	// 10.0.0.1:8080 3 west
	// 10.0.0.2:8080 1 east
}
