package disc

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"
	"testing/synctest"
	"time"
)

type lookup struct {
	set func(query string) int
}

func (l lookup) LookupHost(_ context.Context, host string) ([]string, error) {
	switch l.set(host) {
	case 1, 5, 6:
		return nil, errors.New("temporary failure")
	case 2:
		return nil, nil
	case 3:
		return []string{"::1", "127.0.0.1", "::1"}, nil
	default:
		return []string{"127.0.0.1", "::1"}, nil
	}
}
func (l lookup) LookupSRV(_ context.Context, service, proto, host string) (string, []*net.SRV, error) {
	switch l.set(service + "." + proto + "." + host) {
	case 1, 5, 6:
		return "", nil, errors.New("temporary failure")
	case 2:
		return "", nil, nil
	case 3:
		return "", []*net.SRV{{Target: "two.", Port: 8002}, {Target: "one.", Port: 8001}, {Target: "."}}, nil
	default:
		return "", []*net.SRV{{Target: "one.", Port: 8001}, {Target: "two.", Port: 8002}}, nil
	}
}

func TestDNSWatch(t *testing.T) {
	for _, srv := range []bool{false, true} {
		mode, query := "host", "orders.local"
		if srv {
			mode, query = "srv", "grpc.tcp.orders.local"
		}
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				d := NewDNS(DNSConfig{Host: func(s string) string { return s + ".local" }, SRV: srv})
				start := time.Now()
				calls := 0
				d.resolver = lookup{set: func(q string) int {
					if q != query || time.Since(start) != time.Duration(calls)*15*time.Second {
						t.Fatal(q, calls, time.Since(start))
					}
					calls++
					if calls == 6 {
						cancel()
					}
					return calls
				}}
				var updates [][]Instance
				err := d.Watch(ctx, "orders", func(items []Instance) { updates = append(updates, items) })
				if err != context.Canceled || calls != 6 || len(updates) != 2 || len(updates[0]) != 0 {
					t.Fatal(err, calls, updates)
				}
				addrs := []string{"127.0.0.1:9090", "[::1]:9090"}
				if srv {
					addrs = []string{"one:8001", "two:8002"}
				}
				var want []Instance
				for _, addr := range addrs {
					want = append(want, Instance{ID: addr, Addr: addr, Service: "orders"})
				}
				if !reflect.DeepEqual(updates[1], want) {
					t.Fatal(updates)
				}
			})
		})
	}
}
func TestDNSRequiresHost(t *testing.T) {
	for _, cfg := range []DNSConfig{{}, {Host: func(string) string { return "" }}} {
		if err := NewDNS(cfg).Watch(t.Context(), "orders", nil); err == nil {
			t.Fatal("missing host accepted")
		}
	}
}
