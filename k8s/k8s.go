// Package k8s implements disc discovery from Kubernetes EndpointSlices with
// the API server's HTTP API, using only the standard library.
package k8s

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/disc"
	"github.com/luminyra/resil"
)

// Config controls access to the Kubernetes API server. Its tags let
// github.com/luminyra/conf and YAML or JSON decoders fill it; nest it in a
// service's configuration under env:"K8S" to read K8S_HOST, K8S_NAMESPACE,
// K8S_PORT, K8S_TOKEN_FILE, K8S_CA_FILE and K8S_WATCH_TIMEOUT, with the
// program's prefix when it has one. The zero value discovers Services in
// the pod's own namespace with the pod's service account. Name, Client and
// Logger are set in code.
type Config struct {
	// Host is the API server URL. Empty means the in-cluster address,
	// https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT.
	Host string `yaml:"host" json:"host" env:"HOST" usage:"API server URL; empty for the in-cluster address"`
	// Namespace holds the discovered Services. Empty means the pod's own
	// namespace, read from the service account, or "default" outside a pod.
	Namespace string `yaml:"namespace" json:"namespace" env:"NAMESPACE" usage:"namespace of discovered Services; empty for the pod's own"`
	// Port names the Service port whose number instances carry. Empty
	// selects an unnamed port, or the only port of a single-port Service.
	Port string `yaml:"port" json:"port" env:"PORT" usage:"name of the Service port to discover; empty for a single-port Service"`
	// TokenFile holds the bearer token. It is read before every request,
	// so a rotated projected token is picked up without a restart. Empty
	// means the service account token, which may be absent, as behind
	// kubectl proxy; a TokenFile that is set must exist.
	TokenFile string `yaml:"token_file" json:"token_file" env:"TOKEN_FILE" usage:"bearer token file, re-read on every request; empty for the service account token"`
	// CAFile holds the PEM certificates that verify an https Host. Empty
	// means the service account CA bundle, or the system roots when it is
	// absent. Unused when Client is set.
	CAFile string `yaml:"ca_file" json:"ca_file" env:"CA_FILE" usage:"PEM bundle that verifies the API server; empty for the service account CA"`
	// WatchTimeout is how long the API server keeps one watch open before
	// Watch reopens it from the last resource version. Each watch request
	// is given two more seconds, so a half-open connection cannot stall
	// discovery. The default is five minutes.
	WatchTimeout time.Duration `yaml:"watch_timeout" json:"watch_timeout" env:"WATCH_TIMEOUT" default:"5m" usage:"lifetime of one EndpointSlice watch"`
	// Name maps the discovered service name, such as a protobuf service
	// name, to the Kubernetes Service name. The default is the identity.
	Name func(service string) string `yaml:"-" json:"-"`
	// Client sends API requests, including long-running watches, so its
	// Timeout, when set, must exceed WatchTimeout by two seconds. A copy is
	// used that does not follow redirects, so the token never reaches
	// another host. The default verifies the server with CAFile.
	Client *http.Client `yaml:"-" json:"-"`
	// Logger receives backend errors. Discovery logs the first failed
	// request and every tenth consecutive one at Warn, the others at
	// Debug, and the recovery at Info.
	Logger *slog.Logger `yaml:"-" json:"-"`
}

// Validate reports an invalid host URL, a namespace or port name that is
// not a DNS label, or a watch timeout below one second, each named by its
// key, so that conf reports them as fields such as k8s.host. Zero values
// mean their defaults. New calls it.
func (cfg Config) Validate() error {
	var errs []error
	if cfg.Host != "" {
		if _, err := serverURL(cfg.Host); err != nil {
			errs = append(errs, fieldError{"host", err})
		}
	}
	if !label(cfg.Namespace) {
		errs = append(errs, fieldError{"namespace", errors.New("must be a lowercase DNS label")})
	}
	if !label(cfg.Port) {
		errs = append(errs, fieldError{"port", errors.New("must be a lowercase DNS label")})
	}
	if cfg.WatchTimeout != 0 && cfg.WatchTimeout < time.Second {
		errs = append(errs, fieldError{"watch_timeout", errors.New("must be at least 1s")})
	}
	return errors.Join(errs...)
}

// label reports whether s is empty or holds only lowercase letters, digits
// and inner hyphens, at most 63 of them.
func label(s string) bool {
	return len(s) <= 63 && !strings.HasPrefix(s, "-") && !strings.HasSuffix(s, "-") &&
		!strings.ContainsFunc(s, func(r rune) bool { return !('a' <= r && r <= 'z' || '0' <= r && r <= '9' || r == '-') })
}

// fieldError is an error about one setting of Config. conf reports each as
// a FieldError of its own, with Field set to the key.
type fieldError struct {
	field string
	err   error
}

func (e fieldError) Error() string { return e.field + ": " + e.err.Error() }
func (e fieldError) Field() string { return e.field }
func (e fieldError) Unwrap() error { return e.err }

// serverURL returns addr without a trailing slash after checking that it is
// an http or https URL without credentials, query or fragment.
func serverURL(addr string) (string, error) {
	addr = strings.TrimRight(addr, "/")
	u, err := url.Parse(addr)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("invalid API server URL")
	}
	return addr, nil
}

// serviceAccountDir holds the credentials Kubernetes mounts into a pod.
var serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

const (
	defaultWatchTimeout = 5 * time.Minute
	// watchMargin is the time a watch request allows the server to end
	// the stream after its timeout.
	watchMargin = 2 * time.Second
	// warnEvery is how many consecutive failed requests pass between Warn
	// records.
	warnEvery = 10
	// maxErrorBody bounds the response body kept in a statusError.
	maxErrorBody = 512
	// serviceLabel selects the EndpointSlices of a Service.
	serviceLabel = "kubernetes.io/service-name"
)

// Kubernetes is a discoverer backed by the EndpointSlices of Services.
type Kubernetes struct {
	cfg           Config
	tokenOptional bool
}

// New validates cfg and loads the CA bundle without making a request to the
// API server. Outside a cluster, Host must be set.
func New(cfg Config) (*Kubernetes, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("k8s: %w", err)
	}
	if cfg.Host == "" {
		host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" {
			return nil, errors.New("k8s: host: KUBERNETES_SERVICE_HOST is unset outside a cluster")
		}
		cfg.Host = "https://" + net.JoinHostPort(host, cmp.Or(port, "443"))
	}
	cfg.Host, _ = serverURL(cfg.Host)
	if cfg.Namespace == "" {
		namespace, _ := os.ReadFile(filepath.Join(serviceAccountDir, "namespace"))
		cfg.Namespace = cmp.Or(strings.TrimSpace(string(namespace)), "default")
	}
	k := &Kubernetes{tokenOptional: cfg.TokenFile == ""}
	cfg.TokenFile = cmp.Or(cfg.TokenFile, filepath.Join(serviceAccountDir, "token"))
	cfg.WatchTimeout = cmp.Or(cfg.WatchTimeout, defaultWatchTimeout)
	var client http.Client
	if cfg.Client != nil {
		client = *cfg.Client
	} else if strings.HasPrefix(cfg.Host, "https:") {
		roots, err := loadCA(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("k8s: ca_file: %w", err)
		}
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
		client.Transport = transport
	}
	if client.Timeout > 0 && client.Timeout < cfg.WatchTimeout+watchMargin {
		return nil, fmt.Errorf("k8s: client timeout %v is shorter than a watch of %v", client.Timeout, cfg.WatchTimeout+watchMargin)
	}
	// Redirects can cross trust boundaries. Never forward the token to another host.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	cfg.Client = &client
	if cfg.Name == nil {
		cfg.Name = func(service string) string { return service }
	}
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	k.cfg = cfg
	return k, nil
}

// loadCA reads a PEM bundle. Without a file it reads the service account
// bundle, or returns nil roots, meaning the system's, when that is absent.
func loadCA(file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(cmp.Or(file, filepath.Join(serviceAccountDir, "ca.crt")))
	if file == "" && errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("no PEM certificates")
	}
	return roots, nil
}

// statusError carries the status and reason of a failed API response.
type statusError struct {
	status int
	body   string
}

// Error reports the HTTP status returned by the API server and its reason.
func (s statusError) Error() string {
	if s.body == "" {
		return fmt.Sprintf("k8s: API server returned HTTP %d", s.status)
	}
	return fmt.Sprintf("k8s: API server returned HTTP %d: %s", s.status, s.body)
}

// errGone reports a resource version too old to watch from, after which
// Watch lists again.
var errGone = statusError{status: http.StatusGone, body: "resource version expired"}

// fatal reports an answer that retrying with the same configuration cannot
// change: a bad request, missing credentials or permissions, or an API
// server without discovery.k8s.io/v1.
func fatal(err error) bool {
	status, ok := errors.AsType[statusError](err)
	return ok && (status.status == 400 || status.status == 401 || status.status == 403 || status.status == 404)
}

// open sends a GET request and returns the body of a 2xx response, which
// the caller closes.
func (k *Kubernetes) open(ctx context.Context, path string, query url.Values) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, k.cfg.Host+path+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	token, err := os.ReadFile(k.cfg.TokenFile)
	switch {
	case err == nil:
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	case !k.tokenOptional || !errors.Is(err, os.ErrNotExist):
		return nil, fmt.Errorf("k8s: token: %w", err)
	}
	resp, err := k.cfg.Client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusGone {
			return nil, errGone
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		var status apiStatus
		if json.Unmarshal(body, &status) == nil && status.Message != "" {
			body = []byte(status.Message)
		}
		return nil, statusError{resp.StatusCode, strings.TrimSpace(strings.ToValidUTF8(string(body), "�"))}
	}
	return resp.Body, nil
}

// Watch lists the EndpointSlices of the Service that Config.Name maps
// service to, publishes their endpoints, then watches for changes from the
// list's resource version. It reopens a watch that ends from the last
// version seen, including bookmarks, and lists again when the API server
// reports that version expired (HTTP 410 Gone). Instances are the ready
// endpoints, or, while none is ready, the serving ones that are
// terminating, sorted by address. Transient failures keep the last snapshot
// and are retried with backoff; a 400, 401, 403 or 404 answer ends Watch
// with the error.
func (k *Kubernetes) Watch(ctx context.Context, service string, update func([]disc.Instance)) error {
	name := k.cfg.Name(service)
	if name == "" {
		return errors.New("k8s: service name is required")
	}
	w := &watcher{k: k, service: service, update: update,
		path:     "/apis/discovery.k8s.io/v1/namespaces/" + url.PathEscape(k.cfg.Namespace) + "/endpointslices",
		selector: serviceLabel + "=" + name}
	retry := resil.Retry{MaxDelay: 5 * time.Second}
	for failures := 0; ctx.Err() == nil; {
		var err error
		if w.version == "" {
			err = w.list(ctx)
		} else {
			start := time.Now()
			err = w.watch(ctx)
			// Proxies may close a successful watch immediately. Avoid a hot
			// reconnect loop without delaying normal long-lived watches.
			if delay := 100*time.Millisecond - time.Since(start); err == nil && delay > 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(delay):
				}
			}
		}
		if w.answered && failures > 0 {
			k.cfg.Logger.InfoContext(ctx, "Kubernetes discovery recovered", "service", name, "failures", failures)
			failures = 0
		}
		switch {
		case err == nil:
			continue
		case errors.Is(err, errGone):
			k.cfg.Logger.DebugContext(ctx, "Kubernetes resource version expired; listing again", "service", name, "version", w.version)
			w.version = ""
			continue
		case fatal(err):
			return err
		case ctx.Err() != nil:
			return ctx.Err()
		}
		failures++
		level := slog.LevelDebug
		if failures%warnEvery == 1 {
			level = slog.LevelWarn
		}
		k.cfg.Logger.Log(ctx, level, "Kubernetes discovery request failed", "service", name, "failures", failures, "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(retry.Backoff(failures)):
		}
	}
	return ctx.Err()
}

// watcher holds the state of one Watch call.
type watcher struct {
	k        *Kubernetes
	service  string
	update   func([]disc.Instance)
	path     string
	selector string
	// version is the resource version to watch from; empty means list.
	version string
	// slices holds the Service's EndpointSlices by name.
	slices map[string]endpointSlice
	// answered reports that the last request got a 2xx response.
	answered bool
	last     []disc.Instance
	sent     bool
}

func (w *watcher) list(ctx context.Context) error {
	w.answered = false
	body, err := w.k.open(ctx, w.path, url.Values{"labelSelector": {w.selector}})
	if err != nil {
		return err
	}
	defer body.Close()
	var list struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Items []endpointSlice `json:"items"`
	}
	if err := json.NewDecoder(body).Decode(&list); err != nil {
		return err
	}
	w.answered = true
	w.slices = make(map[string]endpointSlice, len(list.Items))
	for _, slice := range list.Items {
		w.slices[slice.Metadata.Name] = slice
	}
	w.version = list.Metadata.ResourceVersion
	w.publish()
	return nil
}

// watch streams events until the server ends the watch, which returns nil,
// or an error occurs.
func (w *watcher) watch(ctx context.Context) error {
	w.answered = false
	timeout := w.k.cfg.WatchTimeout
	ctx, cancel := context.WithTimeout(ctx, timeout+watchMargin)
	defer cancel()
	body, err := w.k.open(ctx, w.path, url.Values{
		"labelSelector":       {w.selector},
		"watch":               {"true"},
		"resourceVersion":     {w.version},
		"allowWatchBookmarks": {"true"},
		"timeoutSeconds":      {strconv.Itoa(int(timeout / time.Second))},
	})
	if err != nil {
		return err
	}
	defer body.Close()
	w.answered = true
	dec := json.NewDecoder(body)
	for {
		var ev struct {
			Type   string          `json:"type"`
			Object json.RawMessage `json:"object"`
		}
		if err := dec.Decode(&ev); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if ev.Type == "ERROR" {
			var status apiStatus
			if err := json.Unmarshal(ev.Object, &status); err != nil {
				return err
			}
			if status.Code == http.StatusGone {
				return errGone
			}
			return statusError{status.Code, status.Message}
		}
		var slice endpointSlice
		if err := json.Unmarshal(ev.Object, &slice); err != nil {
			return err
		}
		switch ev.Type {
		case "ADDED", "MODIFIED":
			w.slices[slice.Metadata.Name] = slice
		case "DELETED":
			delete(w.slices, slice.Metadata.Name)
		case "BOOKMARK":
		default:
			return fmt.Errorf("k8s: unknown watch event type %q", ev.Type)
		}
		w.version = cmp.Or(slice.Metadata.ResourceVersion, w.version)
		if ev.Type != "BOOKMARK" {
			w.publish()
		}
	}
}

// publish delivers the current instances when they changed, and always
// the first time.
func (w *watcher) publish() {
	items := instances(w.service, w.k.cfg.Port, w.slices)
	if w.sent && slices.EqualFunc(w.last, items, disc.Instance.Equal) {
		return
	}
	// Save an independent snapshot before invoking application code.
	w.last, w.sent = slices.Clone(items), true
	for i := range items {
		items[i].Meta = maps.Clone(items[i].Meta)
	}
	w.update(items)
}

// apiStatus is the metav1.Status of a failed request or an ERROR event.
type apiStatus struct {
	Code    int    `json:"code"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// endpointSlice holds the fields of a discovery.k8s.io/v1 EndpointSlice
// that discovery uses.
type endpointSlice struct {
	Metadata struct {
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Endpoints []endpoint `json:"endpoints"`
	Ports     []port     `json:"ports"`
}

type endpoint struct {
	Addresses  []string `json:"addresses"`
	Conditions struct {
		Ready       *bool `json:"ready"`
		Serving     *bool `json:"serving"`
		Terminating *bool `json:"terminating"`
	} `json:"conditions"`
	TargetRef *struct {
		Kind string `json:"kind"`
		Name string `json:"name"`
	} `json:"targetRef"`
	NodeName string `json:"nodeName"`
	Zone     string `json:"zone"`
	Hints    struct {
		ForZones []struct {
			Name string `json:"name"`
		} `json:"forZones"`
	} `json:"hints"`
}

type port struct {
	Name        string `json:"name"`
	Port        *int32 `json:"port"`
	Protocol    string `json:"protocol"`
	AppProtocol string `json:"appProtocol"`
}

// Meta keys set on Kubernetes instances besides disc.MetaProtocol.
const (
	// MetaPod is the name of the endpoint's Pod.
	MetaPod = "pod"
	// MetaNode is the name of the endpoint's node.
	MetaNode = "node"
	// MetaZoneHints lists, comma-separated, the zones that topology-aware
	// routing assigned the endpoint to.
	MetaZoneHints = "zone_hints"
)

// selectPort returns the TCP port named name, or the only port of a slice
// when name is empty.
func selectPort(ports []port, name string) (string, string, bool) {
	tcp := func(p port) bool { return p.Port != nil && (p.Protocol == "" || p.Protocol == "TCP") }
	for _, p := range ports {
		if p.Name == name && tcp(p) {
			return strconv.Itoa(int(*p.Port)), p.AppProtocol, true
		}
	}
	if name == "" && len(ports) == 1 && tcp(ports[0]) {
		return strconv.Itoa(int(*ports[0].Port)), ports[0].AppProtocol, true
	}
	return "", "", false
}

// instances returns the ready endpoints of the slices, or the serving
// terminating ones when none is ready, deduplicated and sorted by address.
func instances(service, portName string, all map[string]endpointSlice) []disc.Instance {
	n := 0
	for _, slice := range all {
		n += len(slice.Endpoints)
	}
	ready, draining := make([]disc.Instance, 0, n), []disc.Instance(nil)
	// Visit slices in name order, so that an address listed by two of
	// them, as while a slice is replaced, keeps the same attributes.
	for _, name := range slices.Sorted(maps.Keys(all)) {
		slice := all[name]
		portNumber, protocol, ok := selectPort(slice.Ports, portName)
		if !ok {
			continue
		}
		for _, ep := range slice.Endpoints {
			if len(ep.Addresses) == 0 {
				continue
			}
			c := ep.Conditions
			isReady := c.Ready == nil || *c.Ready
			serving := isReady
			if c.Serving != nil {
				serving = *c.Serving
			}
			terminating := c.Terminating != nil && *c.Terminating
			if !isReady && !(serving && terminating) {
				continue
			}
			addr := net.JoinHostPort(ep.Addresses[0], portNumber)
			inst := disc.Instance{ID: addr, Service: service, Addr: addr, Zone: ep.Zone}
			inst.Meta = endpointMeta(ep, protocol)
			if isReady {
				ready = append(ready, inst)
			} else {
				draining = append(draining, inst)
			}
		}
	}
	items := ready
	if len(items) == 0 {
		items = draining
	}
	slices.SortStableFunc(items, func(a, b disc.Instance) int { return strings.Compare(a.Addr, b.Addr) })
	return slices.CompactFunc(items, func(a, b disc.Instance) bool { return a.Addr == b.Addr })
}

func endpointMeta(ep endpoint, protocol string) map[string]string {
	n := len(ep.Hints.ForZones)
	if protocol == "" && ep.NodeName == "" && n == 0 && (ep.TargetRef == nil || ep.TargetRef.Kind != "Pod") {
		return nil
	}
	meta := make(map[string]string, 4)
	if protocol != "" {
		meta[disc.MetaProtocol] = protocol
	}
	if ep.TargetRef != nil && ep.TargetRef.Kind == "Pod" {
		meta[MetaPod] = ep.TargetRef.Name
	}
	if ep.NodeName != "" {
		meta[MetaNode] = ep.NodeName
	}
	if n > 0 {
		zones := make([]string, n)
		for i, z := range ep.Hints.ForZones {
			zones[i] = z.Name
		}
		meta[MetaZoneHints] = strings.Join(zones, ",")
	}
	return meta
}
