package disc

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/resil"
)

// AnnouncerConfig controls registration timeouts and retry delays. Its tags
// let github.com/luminyra/conf and YAML or JSON decoders fill Timeout; nest
// it in a service's configuration under env:"ANNOUNCE" to read
// ANNOUNCE_TIMEOUT. Retry, Logger and Addr are set in code.
type AnnouncerConfig struct {
	// Timeout bounds each registration or deregistration, defaulting to five
	// seconds. It is also the most SetReady waits, so a SetReady(false)
	// that withdraws the instance returns within Timeout; give the
	// lifecycle's readiness withdrawal at least this long.
	Timeout time.Duration `yaml:"timeout" json:"timeout" env:"TIMEOUT" default:"5s" usage:"time limit of each registration or withdrawal"`
	// Retry supplies backoff delays after failures and lost registrations.
	// A zero MaxDelay means 30 seconds, so that an instance registers soon
	// after a long registry outage ends.
	Retry resil.Retry `yaml:"-" json:"-"`
	// Logger receives registration failures and losses at Warn level.
	Logger *slog.Logger `yaml:"-" json:"-"`
	// Addr, when set, returns the host:port to announce. It is called on
	// the first SetReady(true) rather than at construction, so the address
	// may come from a listener bound to port 0 after it starts. Set either
	// Addr or the Instance's Addr, not both. If Addr fails or returns an
	// invalid address, the announcer logs the error at Error and stays
	// unready; the next SetReady(true) calls it again.
	Addr func() (string, error) `yaml:"-" json:"-"`
}

// Validate reports a negative timeout, named by its key, so that conf
// reports it as a field such as announce.timeout.
func (cfg AnnouncerConfig) Validate() error {
	if cfg.Timeout < 0 {
		return fieldError{"timeout", errors.New("must not be negative")}
	}
	return nil
}

// fieldError is an error about one setting of a configuration. conf reports
// each as a FieldError of its own, with Field set to the key.
type fieldError struct {
	field string
	err   error
}

func (e fieldError) Error() string { return e.field + ": " + e.err.Error() }
func (e fieldError) Field() string { return e.field }
func (e fieldError) Unwrap() error { return e.err }

// Announcer registers an endpoint while it is ready. Add it last with srv.Serve
// so withdrawal reaches the registry before the service drains.
type Announcer struct {
	registrar Registrar
	inst      Instance
	cfg       AnnouncerConfig

	resolve sync.Mutex // serializes calls of cfg.Addr

	mu       sync.Mutex
	resolved bool // inst holds its final Addr and ID
	base     context.Context
	latest   *readiness
	done     chan struct{}
	stopErr  error
}

type readiness struct {
	ctx       context.Context
	cancel    context.CancelFunc
	ready     bool
	stop      bool
	attempted chan struct{}
}

// defaultMaxRetryDelay caps the wait between registration attempts.
const defaultMaxRetryDelay = 30 * time.Second

// NewAnnouncer constructs an initially unready announcer. Start validates its
// instance, and the first SetReady(true) establishes its registration.
func NewAnnouncer(r Registrar, inst Instance, cfg AnnouncerConfig) *Announcer {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	cfg.Retry.MaxDelay = cmp.Or(cfg.Retry.MaxDelay, defaultMaxRetryDelay)
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	inst.Meta = maps.Clone(inst.Meta)
	return &Announcer{registrar: r, inst: inst, cfg: cfg, done: make(chan struct{})}
}

// Start validates the instance and starts readiness processing without contacting
// the registry. An empty instance ID becomes "<service>-<hostname>-<port>-<pid>".
// The address must name a reachable host: a wildcard such as 0.0.0.0 or [::],
// as a listener bound to all interfaces reports, is rejected. An address
// from AnnouncerConfig.Addr is checked the same way when it is first
// evaluated.
func (a *Announcer) Start(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.latest != nil {
		return errors.New("disc: announcer has already started or stopped")
	}
	if a.registrar == nil || strings.TrimSpace(a.inst.Service) == "" {
		return errors.New("disc: announcer requires a registrar, service name and host:port address")
	}
	if a.cfg.Addr != nil {
		if a.inst.Addr != "" {
			return errors.New("disc: announcer takes the instance address or AnnouncerConfig.Addr, not both")
		}
	} else {
		inst, err := a.complete(a.inst.Addr)
		if err != nil {
			return err
		}
		a.inst, a.resolved = inst, true
	}
	a.base = context.WithoutCancel(ctx)
	a.set(a.base, false, false)
	go a.run()
	return nil
}

// complete returns the instance with addr, after checking it, and with the
// default ID when it has none.
func (a *Announcer) complete(addr string) (Instance, error) {
	host, port, err := net.SplitHostPort(addr)
	number, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || portErr != nil || number == 0 {
		return Instance{}, errors.New("disc: announcer requires a host:port address, not " + strconv.Quote(addr))
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return Instance{}, errors.New("disc: announcer address " + addr + " is a wildcard; announce a reachable host")
	}
	inst := a.inst
	inst.Addr = addr
	if inst.ID == "" {
		name, err := os.Hostname()
		if err != nil {
			return Instance{}, err
		}
		// The process ID keeps two processes on one host and port apart,
		// such as the generations of a srv binary upgrade, so that the old
		// one withdrawing does not remove the new one.
		inst.ID = inst.Service + "-" + name + "-" + port + "-" + strconv.Itoa(os.Getpid())
	}
	return inst, nil
}

// resolveAddr evaluates AnnouncerConfig.Addr once it is needed and reports
// whether the instance has its address. It runs outside mu, so a slow Addr
// does not hold up Shutdown.
func (a *Announcer) resolveAddr() bool {
	a.resolve.Lock()
	defer a.resolve.Unlock()
	a.mu.Lock()
	done := a.resolved || a.latest == nil || a.latest.stop
	a.mu.Unlock()
	if done {
		return true // SetReady itself ignores an announcer that is not running
	}
	addr, err := a.cfg.Addr()
	var inst Instance
	if err == nil {
		inst, err = a.complete(addr)
	}
	if err != nil {
		a.cfg.Logger.Error("service registration address unavailable", "service", a.inst.Service, "err", err)
		return false
	}
	// Only unready states have run so far, and they do not read inst.
	a.mu.Lock()
	a.inst, a.resolved = inst, true
	a.mu.Unlock()
	return true
}

// set replaces the desired state while holding mu. Canceling the superseded
// state interrupts an old registry request, retry timer, or readiness waiter.
func (a *Announcer) set(parent context.Context, ready, stop bool) *readiness {
	if a.latest != nil {
		a.latest.cancel()
	}
	ctx, cancel := context.WithCancel(parent)
	state := &readiness{ctx: ctx, cancel: cancel, ready: ready, stop: stop, attempted: make(chan struct{})}
	a.latest = state
	return state
}

// SetReady attempts to register or withdraw synchronously, and returns
// within Timeout (plus the time AnnouncerConfig.Addr takes, on the first
// SetReady(true)) even when the registry has not answered.
// A newer desired state supersedes pending work. Failed requests are retried
// in the background while that state is still desired.
func (a *Announcer) SetReady(ready bool) {
	if ready && !a.resolveAddr() {
		return
	}
	a.mu.Lock()
	state := a.latest
	if state == nil || state.stop {
		a.mu.Unlock()
		return
	}
	if ready != state.ready {
		state = a.set(a.base, ready, false)
	}
	a.mu.Unlock()
	select {
	case <-state.attempted:
	case <-state.ctx.Done():
	case <-time.After(a.cfg.Timeout):
	}
}

// Wait blocks until Shutdown has completed, then returns nil.
func (a *Announcer) Wait() error {
	<-a.done
	return nil
}

// Shutdown withdraws any remaining registration and finishes the announcer.
// The context bounds the wait and the final deregistration, which also
// stops after Timeout. A registry request in flight is canceled first; a
// Registrar may take a moment to return from it, such as the two seconds
// github.com/luminyra/disc/consul allows for cleaning up a canceled
// registration.
func (a *Announcer) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	switch {
	case a.latest == nil:
		state := a.set(ctx, false, true)
		state.cancel()
		close(a.done)
	case !a.latest.stop:
		a.set(ctx, false, true)
	}
	a.mu.Unlock()
	select {
	case <-a.done:
		return a.stopErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *Announcer) run() {
	defer close(a.done)
	var reg registrationState
	for {
		a.mu.Lock()
		state := a.latest
		a.mu.Unlock()
		if state.stop {
			a.stopErr = a.reconcile(state, &reg)
			state.cancel()
			return
		}
		for attempt := 1; state.ctx.Err() == nil; attempt++ {
			err := a.reconcile(state, &reg)
			if attempt == 1 {
				close(state.attempted)
			}
			if err == nil {
				var lost <-chan struct{}
				if reg.lease != nil {
					lost = reg.lease.Done()
				}
				select {
				case <-state.ctx.Done():
					continue
				case <-lost:
					err = reg.lease.Err()
					reg.lease = nil
					attempt = 1
				}
			}
			if state.ctx.Err() == nil {
				a.cfg.Logger.WarnContext(state.ctx, "service registration needs retry", "service", a.inst.Service, "ready", state.ready, "err", err)
				select {
				case <-state.ctx.Done():
				case <-time.After(a.cfg.Retry.Backoff(attempt)):
				}
			}
		}
	}
}

// Only run accesses the lease. Once withdrawal starts, even a failed request
// may already have removed the instance or stopped its renewals.
type registrationState struct {
	lease       Registration
	withdrawing bool
}

func (a *Announcer) reconcile(state *readiness, reg *registrationState) error {
	if reg.lease != nil && (!state.ready || reg.withdrawing) {
		reg.withdrawing = true
		ctx, cancel := context.WithTimeout(state.ctx, a.cfg.Timeout)
		err := reg.lease.Deregister(ctx)
		cancel()
		if err != nil {
			if !state.ready {
				return err
			}
			// Some registrars close the lease on a failed withdrawal. Others
			// support retrying it. Finish the old lease before publishing anew.
			select {
			case <-reg.lease.Done():
			default:
				return err
			}
		}
		reg.lease = nil
		reg.withdrawing = false
	}
	if state.ready && reg.lease == nil {
		ctx, cancel := context.WithTimeout(state.ctx, a.cfg.Timeout)
		defer cancel()
		lease, err := a.registrar.Register(ctx, a.inst)
		reg.lease = lease
		return err
	}
	return nil
}
