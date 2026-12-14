package k8s_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/disc"
	"github.com/luminyra/disc/k8s"
)

// ExampleNew watches the endpoints of a Kubernetes Service from inside a pod,
// using the service account of the pod.
func ExampleNew() {
	k, err := k8s.New(k8s.Config{Namespace: "shop", Port: "grpc"})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err = k.Watch(ctx, "orders.v1.OrderService", func(instances []disc.Instance) {
		for _, in := range instances {
			fmt.Println(in.Addr)
		}
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
