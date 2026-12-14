package disc

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"reflect"
	"slices"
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
		return "", []*net.SRV{{Target: "two.", Port: 8002, Weight: 10}, {Target: "one.", Port: 8001, Weight: 5}, {Target: "two.", Port: 8002, Weight: 30}, {Target: "."}}, nil
	default:
		return "", []*net.SRV{{Target: "one.", Port: 8001, Weight: 5}, {Target: "two.", Port: 8002, Weight: 30}}, nil
	}
}

func TestDNSWatch(t *testing.T) {
	for _, srv := range []bool{false, true} {
		mode, query := "host", "orders.local"
		if srv {
			mode, query = "srv", "http.tcp.orders.local"
		}
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				d := NewDNS(DNSConfig{Host: func(s string) string { return s + ".local" }, SRV: srv, SRVName: "http"})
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
				addrs, weights := []string{"127.0.0.1:9090", "[::1]:9090"}, []uint32{0, 0}
				if srv {
					addrs, weights = []string{"one:8001", "two:8002"}, []uint32{5, 30}
				}
				var want []Instance
				for i, addr := range addrs {
					want = append(want, Instance{ID: addr, Addr: addr, Service: "orders", Weight: weights[i]})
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

type hostFunc func() ([]string, error)

func (f hostFunc) LookupHost(context.Context, string) ([]string, error) { return f() }
func (f hostFunc) LookupSRV(context.Context, string, string, string) (string, []*net.SRV, error) {
	return "", nil, errors.New("unused")
}

type levels struct {
	slog.Handler
	logs []string
}

func (l *levels) Enabled(context.Context, slog.Level) bool { return true }
func (l *levels) Handle(_ context.Context, r slog.Record) error {
	l.logs = append(l.logs, r.Level.String()+" "+r.Message)
	return nil
}

// A name with no records empties the snapshot, so clients stop dialing
// addresses that are gone. Persistent failures surface at Warn, throttled,
// and the recovery at Info.
func TestDNSNotFoundAndLogging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		logs := &levels{}
		d := NewDNS(DNSConfig{Host: func(s string) string { return s }, Logger: slog.New(logs)})
		calls := 0
		d.resolver = hostFunc(func() ([]string, error) {
			calls++
			switch {
			case calls == 1:
				return []string{"10.0.0.1"}, nil
			case calls <= 13:
				return nil, errors.New("server misbehaving")
			case calls == 14:
				return nil, &net.DNSError{Err: "no such host", Name: "orders", IsNotFound: true}
			default:
				cancel()
				return nil, &net.DNSError{Err: "operation was canceled", Name: "orders"}
			}
		})
		var updates [][]Instance
		if err := d.Watch(ctx, "orders", func(items []Instance) { updates = append(updates, items) }); err != context.Canceled {
			t.Fatal(err)
		}
		if len(updates) != 2 || len(updates[0]) != 1 || len(updates[1]) != 0 {
			t.Fatal(updates)
		}
		var notable []string
		for _, log := range logs.logs {
			if log != "DEBUG DNS lookup failed" {
				notable = append(notable, log)
			}
		}
		want := []string{"WARN DNS lookup failed", "WARN DNS lookup failed", "INFO DNS lookup recovered"}
		if !slices.Equal(notable, want) || len(logs.logs) != 13 {
			t.Fatal(logs.logs)
		}
	})
}

func TestDNSConfigValidate(t *testing.T) {
	for _, tt := range []struct {
		cfg    DNSConfig
		fields []string
	}{
		{DNSConfig{}, nil},
		{DNSConfig{Port: "8080", Interval: time.Second}, nil},
		{DNSConfig{Port: "0"}, []string{"port"}},
		{DNSConfig{Port: "http", Interval: -1}, []string{"port", "interval"}},
		{DNSConfig{Port: "70000"}, []string{"port"}},
		{DNSConfig{SRVName: "grpc-web"}, nil},
		{DNSConfig{SRVName: "_grpc._tcp", Interval: -1}, []string{"srv_name", "interval"}},
	} {
		var fields []string
		if err := tt.cfg.Validate(); err != nil {
			for _, e := range err.(interface{ Unwrap() []error }).Unwrap() {
				fields = append(fields, e.(interface{ Field() string }).Field())
			}
		}
		if !slices.Equal(fields, tt.fields) {
			t.Errorf("%+v: fields %v", tt.cfg, fields)
		}
	}
}
