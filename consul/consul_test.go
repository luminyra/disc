package consul

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	synctest.Test(t, testWatch)
}

func testWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		if n > 5 {
			t.Error("unexpected query")
			return
		}
		q := r.URL.Query()
		want := []string{"0", "12", "12", "0", "1"}[n-1]
		if r.Method != "GET" || r.URL.Path != "/v1/health/service/orders" || q.Get("dc") != "west" || q.Get("passing") != "true" || q.Get("wait") != "5m0s" || q.Get("index") != want {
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
		fmt.Fprint(w, `[{"Node":{"Meta":{"zone":"east"}},"Service":{"ID":"two","Address":"node","Port":80,"Weights":{"Passing":5,"Warning":1}}},{"Node":{"Address":"::1","Meta":{"zone":"east"}},"Service":{"ID":"one","Port":90,"Meta":{"zone":"west"}}}]`)
	}))
	c, err := New(Config{Addr: srv.URL, Client: srv.Client(), Datacenter: "west"})
	if err != nil {
		t.Fatal(err)
	}
	updates := 0
	err = c.Watch(ctx, "orders", func(items []disc.Instance) {
		updates++
		if updates == 1 {
			if len(items) != 2 || items[0].Service != "orders" || items[0].ID != "one" || items[0].Addr != "[::1]:90" || items[0].Meta["zone"] != "west" ||
				items[0].Zone != "west" || items[0].Weight != 0 || items[1].Zone != "east" || items[1].Weight != 5 {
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

// An agent, or a proxy before it, may answer a blocking query at once with
// nothing new. Such answers are spaced a second apart; an index that moves
// is followed at once.
func TestWatchEarlyAnswers(t *testing.T) {
	for _, tt := range []struct {
		name  string
		index func(n int) string
		want  []time.Duration
	}{
		{"same index", func(int) string { return "7" }, []time.Duration{0, 0, time.Second, 2 * time.Second, 3 * time.Second}},
		{"no index", func(int) string { return "" }, []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second, 4 * time.Second}},
		{"moving index", strconv.Itoa, []time.Duration{0, 0, 0, 0, 0}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				start := time.Now()
				var calls, updates []time.Duration
				c, _ := New(Config{Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
					calls = append(calls, time.Since(start))
					if len(calls) == len(tt.want) {
						cancel()
					}
					w := httptest.NewRecorder()
					if index := tt.index(len(calls)); index != "" {
						w.Header().Set("X-Consul-Index", index)
					}
					fmt.Fprintf(w, `[{"Service":{"ID":"i%d","Address":"node","Port":80}}]`, len(calls))
					return w.Result(), nil
				})}})
				err := c.Watch(ctx, "orders", func([]disc.Instance) { updates = append(updates, time.Since(start)) })
				if err != context.Canceled || !slices.Equal(calls, tt.want) {
					t.Fatal(err, calls)
				}
				// The wait comes after the update, which is never late.
				if !slices.Equal(updates, calls[:len(updates)]) {
					t.Fatal(updates)
				}
			})
		})
	}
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

func TestWaitTime(t *testing.T) {
	for _, tt := range []struct {
		cfg  Config
		want time.Duration
	}{
		{Config{}, 5 * time.Minute},
		{Config{WaitTime: time.Minute}, time.Minute},
		{Config{Client: &http.Client{Timeout: 10 * time.Second}}, 7529 * time.Millisecond},
		{Config{Client: &http.Client{Timeout: time.Hour}}, 5 * time.Minute},
		{Config{WaitTime: 30 * time.Second, Client: &http.Client{Timeout: time.Minute}}, 30 * time.Second},
	} {
		c, err := New(tt.cfg)
		if err != nil || c.cfg.WaitTime != tt.want {
			t.Errorf("%+v: wait = %v, %v", tt.cfg, c.cfg.WaitTime, err)
			continue
		}
		if timeout := c.cfg.Client.Timeout; timeout > 0 && queryTimeout(c.cfg.WaitTime) > timeout {
			t.Errorf("%+v: a query may take %v", tt.cfg, queryTimeout(c.cfg.WaitTime))
		}
	}
	for _, cfg := range []Config{
		{WaitTime: -time.Second},
		{Client: &http.Client{Timeout: 3 * time.Second}},
		{WaitTime: time.Minute, Client: &http.Client{Timeout: 10 * time.Second}},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%+v: accepted", cfg)
		}
	}
}

// Each blocking query carries the wait time and a deadline just past it,
// so a half-open connection cannot stall discovery.
func TestWatchQueryDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c, _ := New(Config{WaitTime: time.Minute, Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			deadline, ok := r.Context().Deadline()
			if r.URL.Query().Get("wait") != "1m0s" || !ok || time.Until(deadline) != time.Minute+time.Minute/16+queryMargin {
				t.Error(r.URL, deadline)
			}
			<-r.Context().Done() // a connection that never answers
			cancel()
			return nil, r.Context().Err()
		})}})
		start := time.Now()
		if err := c.Watch(ctx, "orders", func([]disc.Instance) { t.Error("unexpected update") }); err != context.Canceled {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != queryTimeout(time.Minute) {
			t.Fatal(elapsed)
		}
	})
}

type records struct {
	slog.Handler
	mu   sync.Mutex
	logs []string
}

func (r *records) Enabled(context.Context, slog.Level) bool { return true }
func (r *records) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, rec.Level.String()+" "+rec.Message)
	return nil
}

// Persistent discovery failures surface at Warn, throttled, and the
// recovery at Info.
func TestWatchFailureLogging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls int
		logs := &records{}
		c, _ := New(Config{Logger: slog.New(logs), Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			calls++
			w := httptest.NewRecorder()
			if calls <= 12 {
				w.WriteHeader(500)
			} else {
				fmt.Fprint(w, "[]")
			}
			return w.Result(), nil
		})}})
		_ = c.Watch(ctx, "orders", func([]disc.Instance) { cancel() })
		var levels []string
		for _, log := range logs.logs {
			if log != "DEBUG Consul discovery query failed" {
				levels = append(levels, log)
			}
		}
		want := []string{"WARN Consul discovery query failed", "WARN Consul discovery query failed", "INFO Consul discovery query recovered"}
		if !slices.Equal(levels, want) || len(logs.logs) != 13 {
			t.Fatal(logs.logs)
		}
	})
}

func TestAgentErrorBody(t *testing.T) {
	c, _ := New(Config{Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		w.WriteHeader(403)
		fmt.Fprint(w, "Permission denied: token lacks service:write\n"+strings.Repeat("x", 1000))
		return w.Result(), nil
	})}})
	_, err := c.Register(t.Context(), disc.Instance{ID: "one", Service: "orders", Addr: "host:9000"})
	want := "consul: agent returned HTTP 403: Permission denied: token lacks service:write\n" + strings.Repeat("x", maxErrorBody-45)
	if err == nil || err.Error() != want {
		t.Fatal(err)
	}
}

// The ACL token is not sent to the host a redirect names.
func TestNoRedirects(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("followed a redirect with", r.Header.Get("X-Consul-Token"))
	}))
	defer other.Close()
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer agent.Close()
	shared := &http.Client{}
	c, _ := New(Config{Addr: agent.URL, Token: "secret", Client: shared})
	_, err := c.Register(t.Context(), disc.Instance{ID: "one", Service: "orders", Addr: "host:9000"})
	if status, ok := errors.AsType[statusError](err); !ok || status.status != http.StatusTemporaryRedirect {
		t.Fatal(err)
	}
	if shared.CheckRedirect != nil {
		t.Fatal("changed the caller's client")
	}
}

// A registration whose outcome is unknown is withdrawn; one the agent
// refused is not.
func TestRegisterCleanup(t *testing.T) {
	for _, tt := range []struct {
		name    string
		respond func(*http.Request) (*http.Response, error)
		drops   int
	}{
		{"canceled", func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}, 1},
		{"connection reset", func(*http.Request) (*http.Response, error) { return nil, errors.New("connection reset") }, 1},
		{"refused", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			w.WriteHeader(500)
			return w.Result(), nil
		}, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var drops atomic.Int32
			c, _ := New(Config{Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				if r.URL.EscapedPath() == "/v1/agent/service/deregister/one" {
					if _, ok := r.Context().Deadline(); !ok || r.Context().Err() != nil {
						t.Error("cleanup without its own deadline")
					}
					drops.Add(1)
					return httptest.NewRecorder().Result(), nil
				}
				return tt.respond(r)
			})}})
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			if _, err := c.Register(ctx, disc.Instance{ID: "one", Service: "orders", Addr: "host:9000"}); err == nil {
				t.Fatal("registered")
			}
			if int(drops.Load()) != tt.drops {
				t.Fatal(drops.Load())
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	for _, tt := range []struct {
		cfg    Config
		fields []string
	}{
		{Config{}, nil},
		{Config{Addr: "https://consul:8501/", TTL: time.Second, DeregisterAfter: time.Minute, WaitTime: time.Minute}, nil},
		{Config{Addr: "http://user:pw@consul"}, []string{"addr"}},
		{Config{Addr: "consul:8500", TTL: -time.Second, DeregisterAfter: -1, WaitTime: -1}, []string{"addr", "ttl", "deregister_after", "wait_time"}},
	} {
		var fields []string
		if err := tt.cfg.Validate(); err != nil {
			for _, e := range err.(interface{ Unwrap() []error }).Unwrap() {
				fields = append(fields, e.(interface{ Field() string }).Field())
			}
			if _, err := New(tt.cfg); err == nil || !strings.HasPrefix(err.Error(), "consul: "+fields[0]+" must ") {
				t.Errorf("%+v: New = %v", tt.cfg, err)
			}
		}
		if !slices.Equal(fields, tt.fields) {
			t.Errorf("%+v: fields %v", tt.cfg, fields)
		}
	}
	if c, _ := New(Config{Addr: "https://consul:8501/"}); c.cfg.Addr != "https://consul:8501" {
		t.Fatal(c.cfg.Addr)
	}
}

// Weight and Zone travel as Consul weights and service metadata, without
// changing the caller's Meta.
func TestRegisterWeightZone(t *testing.T) {
	for _, tt := range []struct {
		inst    disc.Instance
		meta    map[string]string
		weights *weights
	}{
		{disc.Instance{ID: "a", Service: "orders", Addr: "host:1"}, nil, nil},
		{disc.Instance{ID: "a", Service: "orders", Addr: "host:1", Weight: 7, Zone: "west"}, map[string]string{"az": "west"}, &weights{7, 1}},
		{disc.Instance{ID: "a", Service: "orders", Addr: "host:1", Zone: "west", Meta: map[string]string{"v": "2"}}, map[string]string{"az": "west", "v": "2"}, nil},
	} {
		var body registerBody
		c, _ := New(Config{ZoneMeta: "az", Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/v1/agent/service/register" {
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
			}
			return httptest.NewRecorder().Result(), nil
		})}})
		reg, err := c.Register(t.Context(), tt.inst)
		if err != nil {
			t.Fatal(err)
		}
		reg.Deregister(t.Context())
		if !maps.Equal(body.Meta, tt.meta) || (body.Weights == nil) != (tt.weights == nil) || (tt.weights != nil && *body.Weights != *tt.weights) || len(tt.inst.Meta) > 1 {
			t.Errorf("%+v: %+v", tt.inst, body)
		}
	}
}
