package disc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// Target returns the service of a "disc:///service" target and true, or
// "" and false for any other target.
func Target(target string) (string, bool) {
	service, ok := strings.CutPrefix(target, "disc:///")
	if !ok || service == "" || strings.ContainsAny(service, "/?#") {
		return "", false
	}
	return service, true
}

// Dialer connects to the instances of one service in turn, as a Discoverer
// reports them, so that an HTTP client reaches a service by name: give
// DialContext to an http.Transport and request https://<service>/..., and
// TLS verifies the server by the service name while the connection goes
// to an instance's address. Each new connection goes to the next instance;
// one that refuses, or does not answer within a second while others remain to
// be tried, is skipped for that dial. Close stops following.
type Dialer struct {
	// Dial makes the connection to an instance. Nil uses a net.Dialer. Set
	// it before the first DialContext and do not change it afterwards:
	// DialContext reads it without a lock.
	Dial func(ctx context.Context, network, addr string) (net.Conn, error)

	service string
	stop    context.CancelFunc

	mu        sync.Mutex
	instances []Instance
	known     chan struct{} // closed at the first snapshot
	next      int
}

// NewDialer follows service in d until Close.
func NewDialer(d Discoverer, service string, cfg FollowConfig) *Dialer {
	ctx, stop := context.WithCancel(context.Background())
	dialer := &Dialer{service: service, stop: stop, known: make(chan struct{})}
	go func() {
		first := true
		_ = Follow(ctx, d, service, cfg, func(items []Instance) {
			dialer.mu.Lock()
			dialer.instances = cloneInstances(items)
			dialer.mu.Unlock()
			if first {
				first = false
				close(dialer.known)
			}
		})
	}()
	return dialer
}

// ErrNoInstances reports a service without instances.
var ErrNoInstances = errors.New("disc: no instances of the service")

const (
	// dialPatience is the most a dial waits for one instance while others
	// remain. It applies without a deadline too: http.Transport dials with a
	// context that has lost the deadline of the request.
	dialPatience = time.Second
	// minDialPatience keeps a deadline shared by many instances from leaving
	// each too little time to answer.
	minDialPatience = 250 * time.Millisecond
)

// DialContext connects to an instance of the service, whatever addr says.
// It waits for the first snapshot until ctx ends. While other instances
// remain to be tried, one gets its share of the time until ctx's deadline,
// and at most a second; the last one gets the rest.
func (d *Dialer) DialContext(ctx context.Context, network, _ string) (net.Conn, error) {
	select {
	case <-d.known:
	case <-ctx.Done():
		return nil, fmt.Errorf("disc: waiting for instances of %s: %w", d.service, ctx.Err())
	}
	d.mu.Lock()
	instances, start := d.instances, d.next
	d.next++
	d.mu.Unlock()
	if len(instances) == 0 {
		return nil, fmt.Errorf("%w %s", ErrNoInstances, d.service)
	}
	dial := d.Dial
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	var errs []error
	for i := range instances {
		conn, err := dialOne(ctx, dial, network, instances[(start+i)%len(instances)].Addr, len(instances)-i)
		if err == nil {
			return conn, nil
		}
		errs = append(errs, err)
		if ctx.Err() != nil {
			break
		}
	}
	return nil, fmt.Errorf("disc: dialing %s: %w", d.service, errors.Join(errs...))
}

// dialOne dials addr, the first of the left instances still to be tried.
func dialOne(ctx context.Context, dial func(context.Context, string, string) (net.Conn, error), network, addr string, left int) (net.Conn, error) {
	if left > 1 {
		limit := dialPatience
		if deadline, ok := ctx.Deadline(); ok {
			limit = min(limit, max(time.Until(deadline)/time.Duration(left), minDialPatience))
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit)
		defer cancel()
	}
	return dial(ctx, network, addr)
}

// Close stops following the service.
func (d *Dialer) Close() { d.stop() }
