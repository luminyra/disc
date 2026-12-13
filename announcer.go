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
// ANNOUNCE_TIMEOUT. Retry and Logger are set in code.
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

	mu      sync.Mutex
	base    context.Context
	latest  *readiness
	done    chan struct{}
	stopErr error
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
// the registry. An empty instance ID becomes "<service>-<hostname>-<port>".
func (a *Announcer) Start(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.latest != nil {
		return errors.New("disc: announcer has already started or stopped")
	}
	host, port, err := net.SplitHostPort(a.inst.Addr)
	number, portErr := strconv.ParseUint(port, 10, 16)
	if a.registrar == nil || strings.TrimSpace(a.inst.Service) == "" || err != nil || host == "" || portErr != nil || number == 0 {
		return errors.New("disc: announcer requires a registrar, service name and host:port address")
	}
	if a.inst.ID == "" {
		name, err := os.Hostname()
		if err != nil {
			return err
		}
		a.inst.ID = a.inst.Service + "-" + name + "-" + port
	}
	a.base = context.WithoutCancel(ctx)
	a.set(a.base, false, false)
	go a.run()
	return nil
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

// SetReady attempts to register or withdraw synchronously, within Timeout.
// A newer desired state supersedes pending work. Failed requests are retried
// in the background while that state is still desired.
func (a *Announcer) SetReady(ready bool) {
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
