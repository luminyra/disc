package consul_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/disc"
	"github.com/luminyra/disc/consul"
)

// ExampleNew watches the instances of a service registered with a Consul agent.
func ExampleNew() {
	c, err := consul.New(consul.Config{Addr: "http://127.0.0.1:8500"})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err = c.Watch(ctx, "orders.v1.OrderService", func(instances []disc.Instance) {
		for _, in := range instances {
			fmt.Println(in.ID, in.Addr)
		}
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
