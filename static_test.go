package disc

import (
	"context"
	"errors"
	"testing"
)

func TestStaticWatchesOrderedSnapshots(t *testing.T) {
	a := Instance{ID: "one", Addr: "one:9090", Service: "orders", Meta: map[string]string{"zone": "west"}}
	s := NewStatic(a, Instance{Service: "payments"})
	a.Meta["zone"] = "outside"
	var stops []context.CancelFunc
	type watch struct {
		events chan []Instance
		done   chan error
	}
	start := func() watch {
		ctx, cancel := context.WithCancel(t.Context())
		stops = append(stops, cancel)
		w := watch{make(chan []Instance), make(chan error, 1)}
		go func() { w.done <- s.Watch(ctx, "orders", func(inst []Instance) { w.events <- inst }) }()
		return w
	}
	first, second := start(), start()
	for _, w := range []watch{first, second} {
		got := <-w.events
		if len(got) != 1 || got[0].Meta["zone"] != "west" {
			t.Fatal(got)
		}
		got[0].Meta["zone"] = "callback"
	}
	a.Service = ""
	s.Set("orders", a)
	s.Set("orders", a)
	s.Set("orders")
	a.Meta["zone"] = "caller"
	for _, w := range []watch{first, second} {
		got := <-w.events
		if len(got) != 1 || got[0].Service != "orders" || got[0].Meta["zone"] != "outside" {
			t.Fatal(got)
		}
		if got := <-w.events; len(got) != 0 {
			t.Fatal(got)
		}
	}
	for _, stop := range stops {
		stop()
	}
	for _, w := range []watch{first, second} {
		if err := <-w.done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}
