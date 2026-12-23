package k8s

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/disc"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

const (
	ports = `"ports":[{"name":"grpc","port":9090,"protocol":"TCP","appProtocol":"kubernetes.io/h2c"},{"name":"metrics","port":9100}]`
	// sliceA has a ready Pod endpoint with topology, a draining one and
	// one without conditions, which counts as ready.
	sliceA = `{"metadata":{"name":"orders-a","resourceVersion":"5"},"addressType":"IPv4",` + ports + `,"endpoints":[
		{"addresses":["10.0.0.1"],"conditions":{"ready":true,"serving":true,"terminating":false},"nodeName":"n1","zone":"west",
		 "targetRef":{"kind":"Pod","name":"orders-1"},"hints":{"forZones":[{"name":"west"},{"name":"north"}]}},
		{"addresses":["10.0.0.2"],"conditions":{"ready":false,"serving":true,"terminating":true}},
		{"addresses":["10.0.0.3"],"conditions":{}}]}`
	sliceB = `{"metadata":{"name":"orders-b","resourceVersion":"6"},"addressType":"IPv6",` + ports + `,"endpoints":[
		{"addresses":["fd00::1"],"conditions":{"ready":true},"zone":"east"}]}`
	// sliceA2 has lost its ready endpoints.
	sliceA2 = `{"metadata":{"name":"orders-a","resourceVersion":"11"},` + ports + `,"endpoints":[
		{"addresses":["10.0.0.1"],"conditions":{"ready":false,"serving":false}},
		{"addresses":["10.0.0.3"],"conditions":{"ready":false}}]}`
	// sliceA3 has only a terminating endpoint that still serves.
	sliceA3 = `{"metadata":{"name":"orders-a","resourceVersion":"29"},` + ports + `,"endpoints":[
		{"addresses":["10.0.0.2"],"conditions":{"ready":false,"serving":true,"terminating":true}},
		{"addresses":["10.0.0.4"],"conditions":{"ready":false,"serving":false,"terminating":true}}]}`
)

func list(version string, items ...string) string {
	return `{"kind":"EndpointSliceList","metadata":{"resourceVersion":"` + version + `"},"items":[` + strings.Join(items, ",") + `]}`
}

func event(kind, object string) string { return `{"type":"` + kind + `","object":` + object + "}\n" }

func TestWatch(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	os.WriteFile(tokenFile, []byte("t1\n"), 0o600)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		q := r.URL.Query()
		token := []string{"t1", "t1", "t2", "t2", "t2", "t2", "t2"}[min(n, 7)-1]
		if r.URL.Path != "/apis/discovery.k8s.io/v1/namespaces/shop/endpointslices" || q.Get("labelSelector") != "kubernetes.io/service-name=orders" ||
			r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Accept") != "application/json" {
			t.Error(n, r.URL, r.Header)
		}
		version := []string{"", "10", "20", "", "30", "", "31"}[min(n, 7)-1]
		watching := version != ""
		if watching && (q.Get("watch") != "true" || q.Get("resourceVersion") != version || q.Get("allowWatchBookmarks") != "true" || q.Get("timeoutSeconds") != "300") ||
			!watching && (q.Has("watch") || q.Has("resourceVersion")) {
			t.Error(n, r.URL)
		}
		switch n {
		case 1:
			fmt.Fprint(w, list("10", sliceA, sliceB))
		case 2:
			fmt.Fprint(w, event("MODIFIED", sliceA2))
			w.(http.Flusher).Flush()
			fmt.Fprint(w, event("BOOKMARK", `{"kind":"EndpointSlice","metadata":{"resourceVersion":"20"}}`))
			os.WriteFile(tokenFile, []byte("t2"), 0o600) // rotated
		case 3:
			fmt.Fprint(w, event("ERROR", `{"kind":"Status","code":410,"reason":"Expired","message":"too old resource version: 20 (25)"}`))
		case 4:
			fmt.Fprint(w, list("30", sliceA3))
		case 5:
			w.WriteHeader(http.StatusGone)
		case 6:
			fmt.Fprint(w, list("31", sliceA3))
		case 7:
			fmt.Fprint(w, event("DELETED", sliceA3))
		default:
			t.Error("unexpected request", r.URL)
		}
	}))
	defer srv.Close()
	k, err := New(Config{Host: srv.URL + "/", Namespace: "shop", Port: "grpc", TokenFile: tokenFile,
		Name: func(s string) string { return strings.TrimSuffix(s, ".v1.OrderService") }})
	if err != nil {
		t.Fatal(err)
	}
	var got [][]disc.Instance
	err = k.Watch(ctx, "orders.v1.OrderService", func(items []disc.Instance) {
		got = append(got, slices.Clone(items))
		if len(items) > 0 {
			items[0].Meta = map[string]string{"changed": "by consumer"}
		}
		if len(got) == 4 {
			cancel()
		}
	})
	if err != context.Canceled || calls.Load() != 7 {
		t.Fatal(err, calls.Load())
	}
	const svc = "orders.v1.OrderService"
	h2c := map[string]string{disc.MetaProtocol: "kubernetes.io/h2c"}
	want := [][]disc.Instance{
		{
			{ID: "10.0.0.1:9090", Service: svc, Addr: "10.0.0.1:9090", Zone: "west",
				Meta: map[string]string{disc.MetaProtocol: "kubernetes.io/h2c", MetaPod: "orders-1", MetaNode: "n1", MetaZoneHints: "west,north"}},
			{ID: "10.0.0.3:9090", Service: svc, Addr: "10.0.0.3:9090", Meta: h2c},
			{ID: "[fd00::1]:9090", Service: svc, Addr: "[fd00::1]:9090", Zone: "east", Meta: h2c},
		},
		{{ID: "[fd00::1]:9090", Service: svc, Addr: "[fd00::1]:9090", Zone: "east", Meta: h2c}},
		{{ID: "10.0.0.2:9090", Service: svc, Addr: "10.0.0.2:9090", Meta: h2c}},
		nil,
	}
	got[0][0].Meta = want[0][0].Meta // changed by the consumer after delivery
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v", got)
	}
}

func TestInstances(t *testing.T) {
	tcp := func(name string, number int32, protocol string) port {
		return port{Name: name, Port: &number, Protocol: protocol}
	}
	ep := func(addrs ...string) endpoint { return endpoint{Addresses: addrs} }
	for _, tt := range []struct {
		name   string
		port   string
		slices []endpointSlice
		addrs  []string
	}{
		{"unnamed single port", "", []endpointSlice{{Ports: []port{tcp("", 80, "")}, Endpoints: []endpoint{ep("b"), ep("a"), ep()}}}, []string{"a:80", "b:80"}},
		{"only port by any name", "", []endpointSlice{{Ports: []port{tcp("http", 80, "TCP")}, Endpoints: []endpoint{ep("a")}}}, []string{"a:80"}},
		{"several ports need a name", "", []endpointSlice{{Ports: []port{tcp("http", 80, ""), tcp("admin", 81, "")}, Endpoints: []endpoint{ep("a")}}}, nil},
		{"named port", "admin", []endpointSlice{{Ports: []port{tcp("http", 80, ""), tcp("admin", 81, "")}, Endpoints: []endpoint{ep("a")}}}, []string{"a:81"}},
		{"missing port", "grpc", []endpointSlice{{Ports: []port{tcp("http", 80, "")}, Endpoints: []endpoint{ep("a")}}}, nil},
		{"UDP port", "", []endpointSlice{{Ports: []port{tcp("", 53, "UDP")}, Endpoints: []endpoint{ep("a")}}}, nil},
		{"all ports", "", []endpointSlice{{Ports: []port{{}}, Endpoints: []endpoint{ep("a")}}}, nil},
		{"same address in two slices", "", []endpointSlice{
			{Ports: []port{tcp("", 80, "")}, Endpoints: []endpoint{ep("a")}},
			{Ports: []port{tcp("", 80, "")}, Endpoints: []endpoint{ep("a", "ignored")}},
		}, []string{"a:80"}},
	} {
		all := map[string]endpointSlice{}
		for i, s := range tt.slices {
			all[fmt.Sprint(i)] = s
		}
		var addrs []string
		for _, inst := range instances("svc", tt.port, all) {
			addrs = append(addrs, inst.Addr)
		}
		if !slices.Equal(addrs, tt.addrs) {
			t.Errorf("%s: %v", tt.name, addrs)
		}
	}
}

// In a pod, New reads the API server address from the environment and the
// namespace, token and CA bundle from the service account.
func TestInCluster(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/apis/discovery.k8s.io/v1/namespaces/shop/endpointslices" || r.Header.Get("Authorization") != "Bearer secret" {
			t.Error(r.URL, r.Header)
		}
		fmt.Fprint(w, list("1", `{"metadata":{"name":"s"},"ports":[{"port":80}],"endpoints":[{"addresses":["10.0.0.9"]}]}`))
	}))
	defer srv.Close()
	dir := useServiceAccount(t)
	os.WriteFile(filepath.Join(dir, "namespace"), []byte("shop\n"), 0o600)
	os.WriteFile(filepath.Join(dir, "token"), []byte("secret"), 0o600)
	os.WriteFile(filepath.Join(dir, "ca.crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600)
	u, _ := url.Parse(srv.URL)
	host, port, _ := net.SplitHostPort(u.Host)
	t.Setenv("KUBERNETES_SERVICE_HOST", host)
	t.Setenv("KUBERNETES_SERVICE_PORT", port)
	k, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var addrs []string
	err = k.Watch(ctx, "orders", func(items []disc.Instance) {
		addrs = append(addrs, items[0].Addr)
		cancel()
	})
	if err != context.Canceled || !slices.Equal(addrs, []string{"10.0.0.9:80"}) {
		t.Fatal(err, addrs)
	}
}

func useServiceAccount(t *testing.T) string {
	dir := t.TempDir()
	old := serviceAccountDir
	serviceAccountDir = dir
	t.Cleanup(func() { serviceAccountDir = old })
	return dir
}

func TestNew(t *testing.T) {
	dir := useServiceAccount(t)
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	if _, err := New(Config{}); err == nil || !strings.Contains(err.Error(), "KUBERNETES_SERVICE_HOST") {
		t.Fatal(err)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "bad host")
	if _, err := New(Config{}); err == nil || !strings.Contains(err.Error(), "must be an http or https URL") {
		t.Fatalf("invalid KUBERNETES_SERVICE_HOST: %v", err)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.96.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	k, err := New(Config{})
	if err != nil || k.cfg.Host != "https://10.96.0.1:443" || k.cfg.Namespace != "default" || k.cfg.WatchTimeout != 5*time.Minute ||
		k.cfg.TokenFile != filepath.Join(dir, "token") || k.cfg.Name("x") != "x" {
		t.Fatal(k, err)
	}
	bad := filepath.Join(dir, "bad.crt")
	os.WriteFile(bad, []byte("not PEM"), 0o600)
	for _, cfg := range []Config{
		{Host: "ftp://api"},
		{Host: "https://api", CAFile: filepath.Join(dir, "missing.crt")},
		{Host: "https://api", CAFile: bad},
		{Host: "https://api", Client: &http.Client{Timeout: time.Minute}},
	} {
		if _, err := New(cfg); err == nil || !strings.HasPrefix(err.Error(), "k8s: ") {
			t.Errorf("%+v: %v", cfg, err)
		}
	}
	client := &http.Client{Timeout: time.Hour}
	if k, err := New(Config{Host: "https://api", Client: client}); err != nil || k.cfg.Client == client || client.CheckRedirect != nil {
		t.Fatal(err)
	}
}

func TestConfigValidate(t *testing.T) {
	for _, tt := range []struct {
		cfg    Config
		fields []string
	}{
		{Config{}, nil},
		{Config{Host: "https://api:6443", Namespace: "shop-1", Port: "grpc-web", WatchTimeout: time.Second}, nil},
		{Config{Host: "https://user@api"}, []string{"host"}},
		{Config{Host: "api:6443", Namespace: "Shop", Port: "-grpc", WatchTimeout: time.Millisecond}, []string{"host", "namespace", "port", "watch_timeout"}},
		{Config{Namespace: strings.Repeat("a", 64), Port: "grpc_web"}, []string{"namespace", "port"}},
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

// Answers that retrying cannot change end Watch with the server's reason.
func TestWatchFatal(t *testing.T) {
	for _, tt := range []struct {
		status int
		body   string
		want   string
	}{
		{403, `{"kind":"Status","code":403,"message":"endpointslices is forbidden"}`, "k8s: API server returned HTTP 403: endpointslices is forbidden"},
		{404, "404 page not found\n", "k8s: API server returned HTTP 404: 404 page not found"},
		{401, "", "k8s: API server returned HTTP 401"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tt.status)
			io.WriteString(w, tt.body)
		}))
		k, _ := New(Config{Host: srv.URL})
		err := k.Watch(t.Context(), "orders", func([]disc.Instance) { t.Error("unexpected update") })
		srv.Close()
		if err == nil || err.Error() != tt.want {
			t.Errorf("%d: %v", tt.status, err)
		}
	}
	k, _ := New(Config{Host: "http://api", Name: func(string) string { return "" }})
	if err := k.Watch(t.Context(), "orders", nil); err == nil {
		t.Fatal("empty name accepted")
	}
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

// Transient failures keep the last snapshot and back off; a watch that
// hangs is abandoned after its timeout plus the margin and reopened from
// the same version.
func TestWatchTransient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		var calls []time.Duration
		var versions []string
		respond := func(status int, body string) (*http.Response, error) {
			w := httptest.NewRecorder()
			w.WriteHeader(status)
			io.WriteString(w, body)
			return w.Result(), nil
		}
		logs := &levels{}
		k, err := New(Config{Host: "http://api", WatchTimeout: time.Minute, Logger: slog.New(logs), Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			calls = append(calls, time.Since(start))
			versions = append(versions, r.URL.Query().Get("resourceVersion"))
			switch len(calls) {
			case 1:
				return nil, errors.New("connection refused")
			case 2:
				return respond(500, "etcd unavailable")
			case 3:
				return respond(200, "not JSON")
			case 4:
				return respond(200, list("7", `{"metadata":{"name":"a"},"ports":[{"port":80}],"endpoints":[{"addresses":["10.0.0.1"]}]}`))
			case 5:
				return respond(200, event("ADDED", `{"metadata":{"name":"b","resourceVersion":"7"},"ports":[{"port":80}],"endpoints":[{"addresses":["10.0.0.2"]}]}`)+"{bad")
			case 6:
				<-r.Context().Done() // half-open
				return nil, r.Context().Err()
			case 7:
				return respond(200, event("ERROR", `{"code":500,"message":"internal"}`))
			case 8:
				return respond(200, event("SURPRISE", sliceA))
			case 9:
				return respond(302, "")
			default:
				cancel()
				return nil, ctx.Err()
			}
		})}})
		if err != nil {
			t.Fatal(err)
		}
		updates := 0
		err = k.Watch(ctx, "orders", func([]disc.Instance) { updates++ })
		if err != context.Canceled || updates != 2 {
			t.Fatal(err, updates)
		}
		s := time.Second
		ms := time.Millisecond
		hung := 800*ms + 62*s
		want := []time.Duration{0, 100 * ms, 300 * ms, 700 * ms, 700 * ms, 800 * ms, hung + 200*ms, hung + 600*ms, hung + 1400*ms, hung + 3000*ms}
		if !slices.Equal(calls, want) {
			t.Fatal(calls)
		}
		if !slices.Equal(versions, []string{"", "", "", "", "7", "7", "7", "7", "7", "7"}) {
			t.Fatal(versions)
		}
		if !slices.Equal(logs.logs[:4], []string{"WARN Kubernetes discovery request failed", "DEBUG Kubernetes discovery request failed",
			"DEBUG Kubernetes discovery request failed", "INFO Kubernetes discovery recovered"}) {
			t.Fatal(logs.logs)
		}
	})
}

func TestTokenFile(t *testing.T) {
	useServiceAccount(t)
	var auth []string
	k, _ := New(Config{Host: "http://api", Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		auth = append(auth, r.Header.Get("Authorization"))
		w := httptest.NewRecorder()
		io.WriteString(w, list("1"))
		return w.Result(), nil
	})}})
	ctx, cancel := context.WithCancel(t.Context())
	k.Watch(ctx, "orders", func(items []disc.Instance) {
		if items != nil {
			t.Error(items)
		}
		cancel()
	})
	if !slices.Equal(auth, []string{""}) {
		t.Fatal(auth) // no service account token, as behind kubectl proxy
	}
	missing := filepath.Join(t.TempDir(), "token")
	k, _ = New(Config{Host: "http://api", TokenFile: missing, Logger: slog.New(&levels{})})
	ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := k.Watch(ctx, "orders", nil); err != context.DeadlineExceeded {
		t.Fatal(err)
	}
}

func TestWatchEOFSpacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		count := 0
		k, err := New(Config{Host: "http://api", Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			if !r.URL.Query().Has("watch") {
				io.WriteString(w, list("7", sliceA))
			} else {
				count++
				if count == 3 {
					cancel()
				}
			}
			return w.Result(), nil
		})}})
		if err != nil {
			t.Fatal(err)
		}
		if err := k.Watch(ctx, "orders", func([]disc.Instance) {}); err != context.Canceled || time.Since(start) < 200*time.Millisecond {
			t.Fatalf("reopened after %v: %v", time.Since(start), err)
		}
	})
}

// A watch that fails right after its list succeeds must not list in a loop:
// the first 410 lists again at once, as an expired version needs, and the
// next ones back off, whether they come as a status or as an event. An API
// server error in an open watch backs off the same way.
func TestWatchRepeatedFailureBacksOff(t *testing.T) {
	for name, answer := range map[string]func(http.ResponseWriter){
		"410 status":      func(w http.ResponseWriter) { w.WriteHeader(410) },
		"410 event":       func(w http.ResponseWriter) { io.WriteString(w, event("ERROR", `{"code":410,"message":"expired"}`)) },
		"500 after start": func(w http.ResponseWriter) { io.WriteString(w, event("ERROR", `{"code":500,"message":"internal"}`)) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
				defer cancel()
				watches, healthy := 0, false
				logs := &levels{}
				k, err := New(Config{Host: "http://api", Logger: slog.New(logs), Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
					w := httptest.NewRecorder()
					switch {
					case !r.URL.Query().Has("watch"):
						io.WriteString(w, list("7", sliceA))
					case healthy && r.URL.Query().Get("resourceVersion") == "7":
						io.WriteString(w, event("BOOKMARK", `{"metadata":{"resourceVersion":"8"}}`))
					case healthy:
						cancel()
					default:
						watches++
						healthy = watches == 20
						answer(w)
					}
					return w.Result(), nil
				})}})
				if err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				if err := k.Watch(ctx, "orders", func([]disc.Instance) {}); err != context.Canceled {
					t.Fatalf("%d watches: %v", watches, err)
				}
				// 100 ms doubling to 5 s: at least a minute for 20 failures.
				if d := time.Since(start); d < 50*time.Second {
					t.Errorf("20 failed watches in %v", d)
				}
				warned := 0
				for _, l := range logs.logs {
					if strings.HasPrefix(l, "WARN") {
						warned++
					}
				}
				if warned != 2 || logs.logs[len(logs.logs)-1] != "INFO Kubernetes discovery recovered" {
					t.Error(logs.logs)
				}
			})
		})
	}
}
