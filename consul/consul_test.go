package consul

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/disc"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRegister(t *testing.T) {
	var drops atomic.Int32
	inst := disc.Instance{ID: "zone/a", Service: "orders", Addr: "[::1]:9090", Meta: map[string]string{"zone": "west"}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" || r.Header.Get("X-Consul-Token") != "secret" {
			t.Error(r.Method, r.Header)
		}
		switch r.URL.EscapedPath() {
		case "/v1/agent/service/register":
			var body registerBody
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Address != "::1" || body.Port != 9090 || body.Name != "orders" || body.ID != "zone/a" || body.Meta["zone"] != "west" || body.Check != (check{"15s", "1m0s", "passing"}) {
				t.Error(body, err)
			}
		case "/v1/agent/service/deregister/zone%2Fa":
			if drops.Add(1) == 1 {
				w.WriteHeader(500)
			}
		default:
			t.Error(r.URL)
		}
	}))
	defer srv.Close()
	c, err := New(Config{Addr: srv.URL, Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	r, err := c.Register(ctx, inst)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.Done():
		t.Fatal("setup context ended the lease")
	default:
	}
	if r.Deregister(t.Context()) == nil || r.Deregister(t.Context()) != nil || r.Deregister(t.Context()) != nil || drops.Load() != 2 {
		t.Fatal(drops.Load())
	}
	<-r.Done()
	if r.Err() != nil {
		t.Fatal(r.Err())
	}
}

func TestConsulTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls []time.Duration
		start := time.Now()
		c, err := New(Config{TTL: 3 * time.Second, Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			if r.URL.Path == "/v1/agent/check/pass/service:id" {
				calls = append(calls, time.Since(start))
				if len(calls) > 1 {
					w.WriteHeader(500)
				}
			}
			return w.Result(), nil
		})}})
		if err != nil {
			t.Fatal(err)
		}
		reg, err := c.Register(t.Context(), disc.Instance{ID: "id", Service: "orders", Addr: "host:9000"})
		if err != nil {
			t.Fatal(err)
		}
		<-reg.Done()
		if reg.Err() == nil || !slices.Equal(calls, []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 4 * time.Second}) {
			t.Fatal(calls, reg.Err())
		}
	})
}

func TestWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		if n > 5 {
			t.Error("unexpected query")
			return
		}
		q := r.URL.Query()
		want := []string{"0", "12", "12", "0", "1"}[n-1]
		if r.Method != "GET" || r.URL.Path != "/v1/health/service/orders" || q.Get("dc") != "west" || q.Get("passing") != "true" || q.Get("wait") != "5m" || q.Get("index") != want {
			t.Error(r.URL)
		}
		if n == 2 {
			w.WriteHeader(503)
			return
		}
		if n == 5 {
			w.Header().Set("X-Consul-Index", "31")
			fmt.Fprint(w, "[]")
			return
		}
		w.Header().Set("X-Consul-Index", []string{"12", "", "8", "0"}[n-1])
		fmt.Fprint(w, `[{"Service":{"ID":"two","Address":"node","Port":80}},{"Node":{"Address":"::1"},"Service":{"ID":"one","Port":90,"Meta":{"zone":"west"}}}]`)
	}))
	defer srv.Close()
	c, err := New(Config{Addr: srv.URL, Datacenter: "west"})
	if err != nil {
		t.Fatal(err)
	}
	updates := 0
	err = c.Watch(ctx, "orders", func(items []disc.Instance) {
		updates++
		if updates == 1 {
			if len(items) != 2 || items[0].Service != "orders" || items[0].ID != "one" || items[0].Addr != "[::1]:90" || items[0].Meta["zone"] != "west" {
				t.Error(items)
				return
			}
			items[0].Meta["zone"] = "outside"
		} else {
			if len(items) != 0 {
				t.Error(items)
			}
			cancel()
		}
	})
	if err != context.Canceled || updates != 2 || calls.Load() != 5 {
		t.Fatal(err, updates, calls.Load())
	}
}

func TestWatchTransientBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var calls []time.Duration
		c, _ := New(Config{Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			calls = append(calls, time.Since(start))
			if len(calls) == 1 {
				return nil, errors.New("connection failed")
			}
			w := httptest.NewRecorder()
			if len(calls) == 2 {
				fmt.Fprint(w, "bad json")
			} else {
				w.WriteHeader(403)
			}
			return w.Result(), nil
		})}})
		err := c.Watch(t.Context(), "orders", func([]disc.Instance) { t.Fatal("unexpected update") })
		if err == nil || err.Error() != "consul: agent returned HTTP 403" || !slices.Equal(calls, []time.Duration{0, 100 * time.Millisecond, 300 * time.Millisecond}) {
			t.Fatal(err, calls)
		}
	})
}

func TestInvalidInputs(t *testing.T) {
	for _, cfg := range []Config{{Addr: "ftp://bad"}, {TTL: time.Nanosecond}, {DeregisterAfter: -time.Second}} {
		if _, err := New(cfg); err == nil {
			t.Fatal(cfg)
		}
	}
	c, _ := New(Config{})
	if c.cfg.Addr != "http://127.0.0.1:8500" {
		t.Fatal(c.cfg.Addr)
	}
	if c.Watch(t.Context(), "", nil) == nil {
		t.Fatal("accepted empty service")
	}
	if _, err := c.Register(t.Context(), disc.Instance{}); err == nil {
		t.Fatal("accepted empty instance")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Register(ctx, disc.Instance{ID: "one", Service: "orders", Addr: "host:9000"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
