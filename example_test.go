package disc_test

import (
	"context"
	"fmt"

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
