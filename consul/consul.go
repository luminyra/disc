// Package consul implements disc registration and discovery with the Consul agent HTTP API.
package consul

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/disc"
	"github.com/luminyra/resil"
	"github.com/luminyra/veto"
)

// Config controls access to the local Consul agent. Its tags let
// github.com/luminyra/conf and TOML or JSON decoders fill it; nest it in a
// service's configuration under env:"CONSUL" to read CONSUL_ADDR,
// CONSUL_TOKEN, CONSUL_DATACENTER, CONSUL_TTL, CONSUL_DEREGISTER_AFTER and
// CONSUL_WAIT_TIME and CONSUL_ZONE_META, with the program's prefix when it has one. The keys
// match those of github.com/luminyra/conf/consul.KVConfig. Client and
// Logger are set in code.
type Config struct {
	// Addr is the agent base URL. The default is http://127.0.0.1:8500.
	Addr string `toml:"addr" json:"addr" env:"ADDR" default:"http://127.0.0.1:8500" usage:"Consul agent URL"`
	// Token is an optional ACL token.
	Token string `toml:"token" json:"token" env:"TOKEN" secret:"true" usage:"Consul ACL token"`
	// Datacenter selects the datacenter for discovery queries.
	Datacenter string `toml:"datacenter" json:"datacenter" env:"DATACENTER" usage:"datacenter of discovery queries; empty for the agent's own"`
	// TTL is the check lifetime. The default is 15 seconds.
	TTL time.Duration `toml:"ttl" json:"ttl" env:"TTL" default:"15s" usage:"lifetime of the registration's TTL check, renewed every third of it"`
	// DeregisterAfter is the duration a critical service may remain registered.
	// The default is one minute.
	DeregisterAfter time.Duration `toml:"deregister_after" json:"deregister_after" env:"DEREGISTER_AFTER" default:"1m" usage:"how long the agent keeps a critical registration"`
	// WaitTime is how long a blocking discovery query waits for a change.
	// Each query is given WaitTime, plus the up to WaitTime/16 the agent may
	// add, plus two seconds to answer. The default is five minutes, shortened
	// to fit within Client.Timeout when that is set. It has no default tag,
	// so that zero keeps that adjustment.
	WaitTime time.Duration `toml:"wait_time" json:"wait_time" env:"WAIT_TIME" usage:"wait of blocking discovery queries; zero for 5m, shortened to fit the client timeout"`
	// ZoneMeta is the metadata key that carries an instance's zone, since
	// Consul has none of its own. Register writes Instance.Zone under it in
	// the service metadata; discovery reads the service metadata, then the
	// node metadata, so that a zone set once per agent node applies to all
	// its services. The default is "zone".
	ZoneMeta string `toml:"zone_meta" json:"zone_meta" env:"ZONE_META" default:"zone" usage:"service or node metadata key of an instance's zone"`
	// Client sends agent requests, including blocking discovery queries. A
	// copy is used that does not follow redirects, so the ACL token never
	// reaches another host. Its Timeout, when set, must leave room for
	// blocking queries; see WaitTime.
	Client *http.Client `toml:"-" json:"-"`
	// Logger receives backend errors. Discovery logs the first failed query
	// and every tenth consecutive one at Warn, the others at Debug, and the
	// recovery at Info.
	Logger *slog.Logger `toml:"-" json:"-"`
}

// Validate reports an invalid agent URL or health check or wait duration,
// each named by its key, so that conf reports them as fields such as
// consul.addr. Zero durations mean their defaults. New calls it.
func (cfg Config) Validate() error {
	return veto.All(
		veto.Field("addr", cfg.Addr, func(addr string) error { _, err := agentURL(addr); return err }),
		veto.Field("ttl", cfg.TTL, validTTL),
		veto.Field("deregister_after", cfg.DeregisterAfter, veto.Min[time.Duration](0)),
		veto.Field("wait_time", cfg.WaitTime, veto.Min[time.Duration](0)),
	)
}

// validTTL leaves room to renew the check every third of its lifetime.
var validTTL = veto.NewRule("TTL", "must be at least 3ns", func(ttl time.Duration) bool { return ttl == 0 || ttl/3 > 0 })

// agentURL returns addr, or the default address when it is empty, without
// a trailing slash, after checking that it is an http or https URL without
// credentials, query or fragment.
func agentURL(addr string) (string, error) {
	addr = strings.TrimRight(cmp.Or(addr, "http://127.0.0.1:8500"), "/")
	if veto.URL(addr) != nil || strings.ContainsAny(addr, "?#") {
		return "", veto.Fail("AGENT_URL", "must be an http or https URL without credentials, query or fragment")
	}
	return addr, nil
}

const (
	defaultWaitTime = 5 * time.Minute
	// queryMargin is the time a blocking query allows the agent to answer
	// after the wait and its jitter.
	queryMargin = 2 * time.Second
	// cleanupTimeout bounds the deregistration that follows a registration
	// whose outcome is unknown.
	cleanupTimeout = 2 * time.Second
	// warnEvery is how many consecutive failed discovery queries pass
	// between Warn records.
	warnEvery = 10
	// minQueryGap is the shortest time between two discovery queries when
	// the first brought no new index.
	minQueryGap = time.Second
)

// Consul is a registrar and discoverer backed by a Consul agent.
type Consul struct{ cfg Config }

// New validates cfg without making a request to the agent.
func New(cfg Config) (*Consul, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("consul: %w", err)
	}
	addr, err := agentURL(cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("consul: addr: %w", err)
	}
	cfg.Addr = addr
	cfg.TTL = cmp.Or(cfg.TTL, 15*time.Second)
	cfg.DeregisterAfter = cmp.Or(cfg.DeregisterAfter, time.Minute)
	cfg.ZoneMeta = cmp.Or(cfg.ZoneMeta, "zone")
	client := *cmp.Or(cfg.Client, http.DefaultClient)
	// Redirects can cross trust boundaries. Never forward an ACL token to another agent.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	cfg.Client = &client
	switch {
	case cfg.WaitTime == 0:
		cfg.WaitTime = defaultWaitTime
		if client.Timeout > 0 {
			// Fit wait + wait/16 + margin within the client's timeout.
			cfg.WaitTime = min(cfg.WaitTime, (client.Timeout-queryMargin)*16/17).Truncate(time.Millisecond)
			if cfg.WaitTime < time.Second {
				return nil, fmt.Errorf("consul: client timeout %v is too short for blocking queries", client.Timeout)
			}
		}
	case client.Timeout > 0 && client.Timeout < queryTimeout(cfg.WaitTime):
		return nil, fmt.Errorf("consul: client timeout %v is shorter than a blocking query of %v", client.Timeout, queryTimeout(cfg.WaitTime))
	}
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	return &Consul{cfg: cfg}, nil
}

type check struct {
	// TTL sets how long the agent waits for the next passing heartbeat.
	TTL string
	// DeregisterCriticalServiceAfter sets the time a critical service can remain registered.
	DeregisterCriticalServiceAfter string
	// Status sets the initial health state reported to Consul.
	Status string
}
type service struct {
	// ID identifies the registered instance.
	ID string
	// Service names the service in a Consul health response.
	Service string
	// Address carries the service host separately from its port.
	Address string
	// Name carries the service name when present in an agent payload.
	Name string `json:",omitempty"`
	// Port carries the instance's advertised port.
	Port int
	// Meta carries the registered instance metadata.
	Meta map[string]string
	// Weights carries the instance's DNS and balancing weights.
	Weights *weights `json:",omitempty"`
}
type weights struct {
	// Passing weighs an instance whose checks pass.
	Passing int
	// Warning weighs an instance with a warning check.
	Warning int
}
type healthEntry struct {
	Node struct {
		Address string
		Meta    map[string]string
	}
	Service service
}
type registerBody struct {
	// ID identifies this service instance on the agent.
	ID string
	// Name sets the service name used by discovery queries.
	Name string
	// Address sets the advertised host.
	Address string
	// Port sets the advertised gRPC port.
	Port int
	// Meta publishes the instance metadata with the registration.
	Meta map[string]string
	// Check configures the TTL health check for this instance.
	Check check
	// Weights publishes a set Instance.Weight; Consul's default is 1.
	Weights *weights `json:",omitempty"`
}

// queryTimeout is the most a blocking query with the given wait may take.
func queryTimeout(wait time.Duration) time.Duration {
	return wait + wait/16 + queryMargin
}

// statusError carries the status and the start of the body of a failed
// agent response, where Consul explains the failure.
type statusError struct {
	status int
	body   string
}

// maxErrorBody bounds the response body kept in a statusError.
const maxErrorBody = 512

// Error reports the HTTP status returned by the Consul agent and its reason.
func (s statusError) Error() string {
	if s.body == "" {
		return fmt.Sprintf("consul: agent returned HTTP %d", s.status)
	}
	return fmt.Sprintf("consul: agent returned HTTP %d: %s", s.status, s.body)
}

func (c *Consul) request(ctx context.Context, method, path string, body []byte, out any) (http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.Addr+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.cfg.Token != "" {
		req.Header.Set("X-Consul-Token", c.cfg.Token)
	}
	resp, err := c.cfg.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		return nil, statusError{resp.StatusCode, strings.TrimSpace(strings.ToValidUTF8(string(body), "\uFFFD"))}
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return nil, err
		}
	}
	return resp.Header, nil
}

// Register installs a passing TTL check and starts renewing it independently
// of ctx. A set Weight becomes the service's passing weight, and a set Zone
// is added to its metadata under Config.ZoneMeta. The returned registration owns the renewal loop. When the request
// fails without an answer from the agent, as when ctx ends first, the agent
// may still have registered the instance, so Register deregisters it on a
// best-effort basis, within two seconds, before returning the error.
func (c *Consul) Register(ctx context.Context, inst disc.Instance) (disc.Registration, error) {
	host, rawPort, err := net.SplitHostPort(inst.Addr)
	port, portErr := strconv.ParseUint(rawPort, 10, 16)
	if err != nil || portErr != nil || host == "" || port == 0 || inst.ID == "" || inst.Service == "" {
		return nil, errors.New("consul: registration requires an ID, service and host:port")
	}
	meta := inst.Meta
	if inst.Zone != "" {
		meta = maps.Clone(meta)
		if meta == nil {
			meta = make(map[string]string, 1)
		}
		meta[c.cfg.ZoneMeta] = inst.Zone
	}
	b := registerBody{ID: inst.ID, Name: inst.Service, Address: host, Port: int(port), Meta: meta,
		Check: check{TTL: c.cfg.TTL.String(), DeregisterCriticalServiceAfter: c.cfg.DeregisterAfter.String(), Status: "passing"}}
	if inst.Weight > 0 {
		b.Weights = &weights{Passing: int(inst.Weight), Warning: 1}
	}
	body, _ := json.Marshal(b)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err = c.request(ctx, http.MethodPut, "/v1/agent/service/register", body, nil); err != nil {
		if _, answered := errors.AsType[statusError](err); !answered {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
			defer cancel()
			if _, dropErr := c.request(cleanup, http.MethodPut, "/v1/agent/service/deregister/"+url.PathEscape(inst.ID), nil, nil); dropErr != nil {
				c.cfg.Logger.DebugContext(ctx, "Consul cleanup after failed registration failed", "id", inst.ID, "err", dropErr)
			}
		}
		return nil, err
	}
	run, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &registration{c: c, id: inst.ID, cancel: cancel, done: make(chan struct{})}
	go r.renew(run, time.Now())
	return r, nil
}

type registration struct {
	c         *Consul
	id        string
	cancel    context.CancelFunc
	done      chan struct{}
	mu        sync.Mutex
	err       error
	withdraw  sync.Mutex
	withdrawn bool
}

func (r *registration) renew(ctx context.Context, last time.Time) {
	defer close(r.done)
	tick := time.NewTicker(r.c.cfg.TTL / 3)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		deadline := last.Add(r.c.cfg.TTL)
		renewCtx, cancel := context.WithDeadline(ctx, deadline)
		_, err := r.c.request(renewCtx, http.MethodPut, "/v1/agent/check/pass/"+url.PathEscape("service:"+r.id), nil, nil)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err == nil && time.Now().Before(deadline) {
			last = time.Now()
			continue
		}
		if !time.Now().Before(deadline) {
			r.mu.Lock()
			r.err = fmt.Errorf("consul: TTL expired: %w", cmp.Or(err, context.DeadlineExceeded))
			r.mu.Unlock()
			return
		}
		r.c.cfg.Logger.DebugContext(ctx, "Consul renewal failed", "id", r.id, "err", err)
	}
}

// Done closes when the heartbeat loop ends.
func (r *registration) Done() <-chan struct{} { return r.done }

// Err reports a failure that prevented continued lease renewal.
func (r *registration) Err() error { r.mu.Lock(); defer r.mu.Unlock(); return r.err }

// Deregister stops heartbeats and removes the service from the agent.
func (r *registration) Deregister(ctx context.Context) error {
	r.cancel()
	r.withdraw.Lock()
	defer r.withdraw.Unlock()
	if r.withdrawn {
		return nil
	}
	_, err := r.c.request(ctx, http.MethodPut, "/v1/agent/service/deregister/"+url.PathEscape(r.id), nil, nil)
	r.withdrawn = err == nil
	return err
}

// Watch issues blocking health queries and retains the last good snapshot
// across transient failures. Each instance's Weight is its passing weight
// and its Zone comes from the service or node metadata under
// Config.ZoneMeta. A regressing Consul index starts a fresh query. Consul may
// answer a blocking query early with an unchanged index, so queries that bring
// no newer one start at least a second apart.
func (c *Consul) Watch(ctx context.Context, name string, update func([]disc.Instance)) error {
	if name == "" {
		return errors.New("consul: service name is required")
	}
	var last []disc.Instance
	first := true
	var index uint64
	retry := resil.Retry{MaxDelay: 5 * time.Second}
	wait := c.cfg.WaitTime.String()
	for attempt := 1; ctx.Err() == nil; {
		q := url.Values{"passing": {"true"}, "index": {strconv.FormatUint(index, 10)}, "wait": {wait}}
		if c.cfg.Datacenter != "" {
			q.Set("dc", c.cfg.Datacenter)
		}
		var entries []healthEntry
		sent := time.Now()
		// A half-open connection must not stall discovery past the wait.
		queryCtx, cancel := context.WithTimeout(ctx, queryTimeout(c.cfg.WaitTime))
		h, err := c.request(queryCtx, http.MethodGet, "/v1/health/service/"+url.PathEscape(name)+"?"+q.Encode(), nil, &entries)
		cancel()
		if err != nil {
			if status, ok := errors.AsType[statusError](err); ok && (status.status == 400 || status.status == 401 || status.status == 403) {
				return err
			}
			if ctx.Err() != nil {
				break
			}
			level := slog.LevelDebug
			if attempt%warnEvery == 1 {
				level = slog.LevelWarn
			}
			c.cfg.Logger.Log(ctx, level, "Consul discovery query failed", "service", name, "failures", attempt, "err", err)
			retry.Wait(ctx, attempt)
			attempt++
			continue
		}
		if attempt > 1 {
			c.cfg.Logger.InfoContext(ctx, "Consul discovery query recovered", "service", name, "failures", attempt-1)
		}
		attempt = 1
		next, _ := strconv.ParseUint(h.Get("X-Consul-Index"), 10, 64)
		advanced := next > index
		if next < index {
			index = 0
		} else {
			index = max(1, next)
		}
		items := coll.Map(entries, func(entry healthEntry) disc.Instance {
			s := entry.Service
			inst := disc.Instance{ID: s.ID, Service: name, Addr: net.JoinHostPort(cmp.Or(s.Address, entry.Node.Address), strconv.Itoa(s.Port)),
				Zone: cmp.Or(s.Meta[c.cfg.ZoneMeta], entry.Node.Meta[c.cfg.ZoneMeta]), Meta: s.Meta}
			if s.Weights != nil && s.Weights.Passing > 0 {
				inst.Weight = uint32(min(int64(s.Weights.Passing), math.MaxUint32))
			}
			return inst
		})
		slices.SortFunc(items, func(a, b disc.Instance) int { return strings.Compare(a.ID, b.ID) })
		if first || !slices.EqualFunc(last, items, disc.Instance.Equal) {
			// Save an independent snapshot before invoking application code.
			last = slices.Clone(items)
			for i := range last {
				last[i].Meta = maps.Clone(last[i].Meta)
			}
			first = false
			update(items)
		}
		if !advanced {
			resil.Sleep(ctx, minQueryGap-time.Since(sent))
		}
	}
	return ctx.Err()
}
