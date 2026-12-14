package disc

import (
	"cmp"
	"context"
	"errors"
	"iter"
	"log/slog"
	"slices"
	"time"

	"github.com/luminyra/resil"
)

// FollowConfig controls how Follow restarts a failed watch.
type FollowConfig struct {
	// Retry supplies the delays between restarts after Watch fails. A zero
	// MaxDelay means 30 seconds. The attempt count starts again after a
	// restarted watch delivers a snapshot.
	Retry resil.Retry
	// Logger receives each Watch failure at Warn, with the service, the
	// consecutive failures and the delay before the restart.
	Logger *slog.Logger
	// OnError, when set, is called with each Watch failure before the
	// delay, for a consumer that reports discovery health, such as a gRPC
	// resolver's ReportError.
	OnError func(error)
}

// Follow keeps d.Watch running for service until ctx ends and passes every
// snapshot to update. When Watch returns before ctx ends, Follow waits a
// backoff delay and watches again. The first snapshot after a restart is
// delivered only when it differs from the last one delivered, so a consumer
// such as an HTTP load balancer rebuilds its pool only on real changes.
// Follow returns ctx.Err(). Like Watch, update runs serially, owns the
// slice, and must return promptly.
func Follow(ctx context.Context, d Discoverer, service string, cfg FollowConfig, update func([]Instance)) error {
	retry := cfg.Retry
	retry.MaxDelay = cmp.Or(retry.MaxDelay, 30*time.Second)
	logger := cmp.Or(cfg.Logger, slog.Default())
	var last []Instance
	delivered := false
	failures := 0
	for ctx.Err() == nil {
		fresh := true
		err := d.Watch(ctx, service, func(items []Instance) {
			failures = 0
			if fresh {
				fresh = false
				if delivered && slices.EqualFunc(last, items, Instance.Equal) {
					return
				}
			}
			last, delivered = cloneInstances(items), true
			update(items)
		})
		if ctx.Err() != nil {
			break
		}
		if err == nil {
			err = errors.New("disc: watch ended without an error")
		}
		failures++
		wait := retry.Backoff(failures)
		logger.WarnContext(ctx, "Discovery watch failed", "service", service, "failures", failures, "retry_in", wait, "err", err)
		if cfg.OnError != nil {
			cfg.OnError(err)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

// Snapshots returns an iterator over the snapshots Follow delivers, for a
// consumer that prefers a range loop to a callback. The loop body runs in
// the watch's goroutine, so like an update callback it must return
// promptly; breaking out of the loop stops the watch. The iteration ends
// when ctx ends.
func Snapshots(ctx context.Context, d Discoverer, service string, cfg FollowConfig) iter.Seq[[]Instance] {
	return func(yield func([]Instance) bool) {
		ctx, stop := context.WithCancel(ctx)
		defer stop()
		_ = Follow(ctx, d, service, cfg, func(items []Instance) {
			if ctx.Err() == nil && !yield(items) {
				stop()
			}
		})
	}
}
