//go:build integration

package consul

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/luminyra/disc"
)

func TestRegistrationLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	backend, err := New(Config{Addr: cmp.Or(os.Getenv("CONSUL_ADDR"), "http://127.0.0.1:8500")})
	if err != nil {
		t.Fatal(err)
	}
	service := fmt.Sprintf("orders.v1.OrderService%d", time.Now().UnixNano())
	inst := disc.Instance{ID: "orders-one", Service: service, Addr: "127.0.0.1:9090", Meta: map[string]string{"zone": "west"}}
	reg, err := backend.Register(ctx, inst)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if err := reg.Deregister(cleanup); err != nil {
			t.Error(err)
		}
	}()
	published := make(chan bool, 8)
	watchCtx, stop := context.WithCancel(ctx)
	defer stop()
	finished := make(chan error, 1)
	go func() {
		finished <- backend.Watch(watchCtx, service, func(items []disc.Instance) {
			present := false
			for _, item := range items {
				if item.ID == inst.ID && item.Addr == inst.Addr && item.Meta["zone"] == "west" {
					present = true
				}
			}
			select {
			case published <- present:
			case <-watchCtx.Done():
			}
		})
	}()
	wait := func(want bool) {
		t.Helper()
		for {
			select {
			case present := <-published:
				if present == want {
					return
				}
			case err := <-finished:
				t.Fatalf("watch exited before presence %t: %v", want, err)
			case <-ctx.Done():
				t.Fatalf("timed out waiting for presence %t", want)
			}
		}
	}
	wait(true)
	if err := reg.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
	wait(false)
	stop()
	if err := <-finished; err != context.Canceled {
		t.Fatal(err)
	}
}
