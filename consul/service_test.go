package consul

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestJoinDisabled(t *testing.T) {
	d, a, err := Join(ServiceConfig{Address: "0.0.0.0:1"}, "bell", nil, nil)
	if d != nil || a != nil || err != nil {
		t.Fatal(d, a, err)
	}
}

func TestJoinDiscoversOnly(t *testing.T) {
	d, a, err := Join(ServiceConfig{Enabled: true}, "bell", nil, nil)
	if d == nil || a != nil || err != nil {
		t.Fatal(d, a, err)
	}
}

func TestJoinRegistersWhileReady(t *testing.T) {
	var registered, withdrawn atomic.Int32
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/agent/service/register":
			var body registerBody
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Name != "notify" || body.Address != "bell" || body.Port != 9090 || body.Meta["version"] != "1" {
				t.Error(body, err)
			}
			registered.Add(1)
		case strings.HasPrefix(r.URL.Path, "/v1/agent/service/deregister/"):
			withdrawn.Add(1)
		case strings.HasPrefix(r.URL.Path, "/v1/agent/check/"):
		default:
			t.Error(r.URL)
		}
	}))
	defer agent.Close()
	cfg := ServiceConfig{Enabled: true, Consul: Config{Addr: agent.URL}, Name: "notify", Address: "bell:9090"}
	d, a, err := Join(cfg, "bell", map[string]string{"version": "1"}, nil)
	if d == nil || a == nil || err != nil {
		t.Fatal(d, a, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	a.SetReady(true)
	a.SetReady(false)
	if err := a.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if registered.Load() != 1 || withdrawn.Load() != 1 {
		t.Fatal(registered.Load(), withdrawn.Load())
	}
}

func TestServiceConfigValidate(t *testing.T) {
	for addr, ok := range map[string]bool{"": true, "bell:9090": true, "10.0.0.1:9090": true, "bell": false, ":9090": false, "0.0.0.0:9090": false, "[::]:9090": false} {
		err := ServiceConfig{Enabled: true, Address: addr}.Validate()
		if (err == nil) != ok {
			t.Errorf("%q: %v", addr, err)
		}
		if _, _, err := Join(ServiceConfig{Enabled: true, Address: addr}, "bell", nil, nil); (err == nil) != ok {
			t.Errorf("Join %q: %v", addr, err)
		}
	}
	if err := (ServiceConfig{Address: "bell"}).Validate(); err != nil {
		t.Fatal("a disabled configuration is valid:", err)
	}
	if _, _, err := Join(ServiceConfig{Enabled: true, Address: "bell:9090"}, "", nil, nil); err == nil {
		t.Fatal("registered without a name")
	}
}
