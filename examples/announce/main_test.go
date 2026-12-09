package main

import (
	"bytes"
	"testing"
)

func TestReadyRegistration(t *testing.T) {
	var out bytes.Buffer
	if err := run(&out, "orders:9090"); err != nil {
		t.Fatal(err)
	}
	if want := "registered orders:9090\nwithdrawn orders.v1.OrderService\n"; out.String() != want {
		t.Fatal(out.String())
	}
}

func TestInvalidAddress(t *testing.T) {
	var out bytes.Buffer
	if err := run(&out, "invalid"); err == nil || out.Len() != 0 {
		t.Fatalf("output %s, error %v", &out, err)
	}
	if (registration{}).Err() != nil {
		t.Fatal("local registration unexpectedly failed")
	}
}

func Example() {
	main()
	// Output:
	// registered orders:9090
	// withdrawn orders.v1.OrderService
}
