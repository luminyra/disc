package main

import (
	"bytes"
	"testing"
	"time"

	"github.com/luminyra/srv"
)

func TestReadyRegistration(t *testing.T) {
	var out bytes.Buffer
	if err := run(&out, "orders:9090", srv.Config{}); err != nil {
		t.Fatal(err)
	}
	if want := "registered orders:9090\nwithdrawn orders.v1.OrderService\n"; out.String() != want {
		t.Fatal(out.String())
	}
}

func TestInvalidAddress(t *testing.T) {
	var out bytes.Buffer
	if err := run(&out, "invalid", srv.Config{}); err == nil || out.Len() != 0 {
		t.Fatalf("output %s, error %v", &out, err)
	}
	if (registration{}).Err() != nil {
		t.Fatal("local registration unexpectedly failed")
	}
}

func TestInvalidLifecycle(t *testing.T) {
	var out bytes.Buffer
	if err := run(&out, "orders:9090", srv.Config{DrainDelay: time.Minute}); err == nil || out.Len() != 0 {
		t.Fatalf("output %s, error %v", &out, err)
	}
}

func Example() {
	main()
	// Output:
	// registered orders:9090
	// withdrawn orders.v1.OrderService
}
