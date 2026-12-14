package disc

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/resil"
)

type registerFunc func(context.Context, Instance) (Registration, error)

func (f registerFunc) Register(ctx context.Context, inst Instance) (Registration, error) {
	return f(ctx, inst)
}

type lease struct {
	lost chan struct{}
	drop func(context.Context) error
}

func (l *lease) Done() <-chan struct{}                { return l.lost }
func (l *lease) Err() error                           { return errors.New("lease expired") }
func (l *lease) Deregister(ctx context.Context) error { return l.drop(ctx) }

func TestAnnouncerValidation(t *testing.T) {
	inst := Instance{Service: "orders", Addr: "node:8080"}
	var noop registerFunc = func(context.Context, Instance) (Registration, error) {
		t.Error("registered before ready")
		return nil, nil
	}
	for _, tt := range []struct {
		r    Registrar
		inst Instance
	}{{nil, inst}, {noop, Instance{Addr: "node:80"}}, {noop, Instance{Service: "orders", Addr: "node"}}, {noop, Instance{Service: "orders", Addr: ":9090"}}, {noop, Instance{Service: "orders", Addr: "host:0"}}, {noop, Instance{Service: "orders", Addr: "0.0.0.0:9090"}}, {noop, Instance{Service: "orders", Addr: "[::]:9090"}}} {
		a := NewAnnouncer(tt.r, tt.inst, AnnouncerConfig{})
		if err := a.Start(t.Context()); err == nil {
			t.Fatal(tt.inst)
		}
		a.SetReady(true)
		if err := a.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := a.Wait(); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	a := NewAnnouncer(noop, inst, AnnouncerConfig{})
	if err := a.Start(ctx); err != context.Canceled {
		t.Fatal(err)
	}
	if err := a.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := a.Start(t.Context()); err == nil {
		t.Fatal("second start succeeded")
	}
	a.SetReady(false)
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	a.SetReady(true)
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// Without a configured cap, retries after a long outage stay at most 30
// seconds apart.
func TestAnnouncerRetryCap(t *testing.T) {
	if got := NewAnnouncer(nil, Instance{}, AnnouncerConfig{}).cfg.Retry.Backoff(20); got != 30*time.Second {
		t.Fatal(got)
	}
	if got := NewAnnouncer(nil, Instance{}, AnnouncerConfig{Retry: resil.Retry{MaxDelay: time.Minute}}).cfg.Retry.Backoff(20); got != time.Minute {
		t.Fatal(got)
	}
}

func TestAnnouncerRetryAndLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host, err := os.Hostname()
		if err != nil {
			t.Fatal(err)
		}
		var attempts, drops atomic.Int32
		var lost chan struct{}
		inst := Instance{Service: "orders", Addr: "node:9090", Meta: map[string]string{"zone": "west"}}
		reg := registerFunc(func(ctx context.Context, got Instance) (Registration, error) {
			attempts.Add(1)
			if got.ID != "orders-"+host+"-9090-"+strconv.Itoa(os.Getpid()) || got.Meta["zone"] != "west" {
				t.Error(got)
			}
			if attempts.Load() == 1 {
				return nil, errors.New("offline")
			}
			lost = make(chan struct{})
			return &lease{lost: lost, drop: func(context.Context) error { drops.Add(1); return nil }}, nil
		})
		a := NewAnnouncer(reg, inst, AnnouncerConfig{Retry: resil.Retry{Delay: time.Second}})
		inst.Meta["zone"] = "east"
		if err := a.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		a.SetReady(true)
		if attempts.Load() != 1 {
			t.Fatal(attempts.Load())
		}
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		if attempts.Load() != 1 {
			t.Fatal(attempts.Load())
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if attempts.Load() != 2 {
			t.Fatal(attempts.Load())
		}
		close(lost)
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if attempts.Load() != 3 {
			t.Fatal(attempts.Load())
		}
		a.SetReady(false)
		if drops.Load() != 1 {
			t.Fatal(drops.Load())
		}
		a.SetReady(true)
		if attempts.Load() != 4 {
			t.Fatal(attempts.Load())
		}
		if err := a.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if a.Wait() != nil || drops.Load() != 2 {
			t.Fatal(drops.Load())
		}
	})
}

func TestAnnouncerLatestReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A slow registrar may finish establishment after its context was canceled.
		gate := make(chan struct{})
		var registers, drops int
		reg := registerFunc(func(context.Context, Instance) (Registration, error) {
			registers++
			<-gate
			return &lease{drop: func(context.Context) error { drops++; return nil }}, nil
		})
		a := NewAnnouncer(reg, Instance{ID: "one", Service: "orders", Addr: "node:9090"}, AnnouncerConfig{})
		if err := a.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		go a.SetReady(true)
		synctest.Wait()
		go a.SetReady(false)
		synctest.Wait()
		go a.SetReady(true)
		synctest.Wait()
		close(gate)
		synctest.Wait()
		if drops != 0 || registers != 1 {
			t.Fatal(drops, registers)
		}
		if err := a.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if drops != 1 {
			t.Fatal(drops)
		}
	})
}

func TestAnnouncerWithdrawalFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("offline")
		var drops atomic.Int32
		reg := registerFunc(func(context.Context, Instance) (Registration, error) {
			return &lease{drop: func(ctx context.Context) error {
				drops.Add(1)
				if drops.Load() == 1 {
					<-ctx.Done()
				}
				return failure
			}}, nil
		})
		a := NewAnnouncer(reg, Instance{ID: "one", Service: "orders", Addr: "node:9090"}, AnnouncerConfig{Timeout: time.Second})
		if err := a.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		a.SetReady(true)
		start := time.Now()
		a.SetReady(false)
		synctest.Wait()
		if time.Since(start) != time.Second || drops.Load() != 1 {
			t.Fatal(time.Since(start), drops.Load())
		}
		time.Sleep(resil.DefaultDelay)
		synctest.Wait()
		if drops.Load() != 2 {
			t.Fatal(drops.Load())
		}
		if err := a.Shutdown(t.Context()); err != failure || drops.Load() != 3 {
			t.Fatal(err, drops.Load())
		}
		if a.Wait() != nil {
			t.Fatal("Wait failed")
		}
	})
}

func TestAnnouncerReadyAfterUnconfirmedWithdrawal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var registrations, withdrawals atomic.Int32
		var visible atomic.Bool
		register := registerFunc(func(context.Context, Instance) (Registration, error) {
			registrations.Add(1)
			visible.Store(true)
			return &lease{lost: make(chan struct{}), drop: func(ctx context.Context) error {
				visible.Store(false)
				if withdrawals.Add(1) <= 2 {
					// The registry applied the withdrawal but its response was lost.
					return errors.New("response lost")
				}
				return nil
			}}, nil
		})
		a := NewAnnouncer(register, Instance{Service: "orders", Addr: "node:9090"}, AnnouncerConfig{})
		if err := a.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer a.Shutdown(t.Context())
		a.SetReady(true)
		a.SetReady(false)
		a.SetReady(true)
		time.Sleep(resil.DefaultDelay)
		synctest.Wait()
		if registrations.Load() != 2 || !visible.Load() {
			t.Fatalf("latest readiness lost after withdrawal: registrations=%d visible=%v", registrations.Load(), visible.Load())
		}
	})
}

func TestAnnouncerReadyWhileWithdrawalInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var registrations atomic.Int32
		withdrawing := make(chan struct{})
		var closed atomic.Bool
		failure := errors.New("lease closed without confirmation")
		r := registerFunc(func(context.Context, Instance) (Registration, error) {
			if registrations.Add(1) > 1 {
				return &lease{drop: func(context.Context) error { return nil }}, nil
			}
			done := make(chan struct{})
			return &lease{lost: done, drop: func(ctx context.Context) error {
				if closed.CompareAndSwap(false, true) {
					close(withdrawing)
					<-ctx.Done()
					close(done)
				}
				return failure
			}}, nil
		})
		a := NewAnnouncer(r, Instance{Service: "orders", Addr: "node:9090"}, AnnouncerConfig{})
		if err := a.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		a.SetReady(true)
		returned := make(chan struct{})
		go func() { a.SetReady(false); close(returned) }()
		<-withdrawing
		a.SetReady(true)
		<-returned
		if registrations.Load() != 2 {
			t.Fatalf("ready returned with an expired registration: %d attempts", registrations.Load())
		}
		if err := a.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

// An address from AnnouncerConfig.Addr is evaluated on the first
// SetReady(true), checked like a static one, and evaluated again after a
// failure.
func TestAnnouncerLateAddress(t *testing.T) {
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	var registered []Instance
	reg := registerFunc(func(_ context.Context, inst Instance) (Registration, error) {
		registered = append(registered, inst)
		return &lease{drop: func(context.Context) error { return nil }}, nil
	})
	answers := []struct {
		addr string
		err  error
	}{{"", errors.New("not listening")}, {"[::]:4321", nil}, {"10.0.0.5:4321", nil}}
	calls := 0
	addr := func() (string, error) {
		answer := answers[calls]
		calls++
		return answer.addr, answer.err
	}
	logs := &levels{}
	a := NewAnnouncer(reg, Instance{Service: "orders"}, AnnouncerConfig{Addr: addr, Logger: slog.New(logs)})
	a.SetReady(true) // not started
	if err := a.Start(t.Context()); err != nil || calls != 0 {
		t.Fatal(err, calls)
	}
	a.SetReady(false)
	for range 2 {
		a.SetReady(true)
	}
	if calls != 2 || len(registered) != 0 || !slices.Equal(logs.logs, []string{"ERROR service registration address unavailable", "ERROR service registration address unavailable"}) {
		t.Fatal(calls, registered, logs.logs)
	}
	a.SetReady(true)
	a.SetReady(false)
	a.SetReady(true)
	if calls != 3 || len(registered) != 2 || registered[1].Addr != registered[0].Addr || registered[0].Addr != "10.0.0.5:4321" || registered[0].ID != "orders-"+host+"-4321-"+strconv.Itoa(os.Getpid()) {
		t.Fatal(calls, registered)
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	a.SetReady(true) // stopped
	if calls != 3 {
		t.Fatal(calls)
	}

	both := NewAnnouncer(reg, Instance{Service: "orders", Addr: "node:9090"}, AnnouncerConfig{Addr: addr})
	if err := both.Start(t.Context()); err == nil {
		t.Fatal("accepted two addresses")
	}
	if err := (AnnouncerConfig{Timeout: -1}).Validate(); err == nil || err.(interface{ Field() string }).Field() != "timeout" || !strings.Contains(err.Error(), "negative") {
		t.Fatal(err)
	}
	if err := (AnnouncerConfig{}).Validate(); err != nil {
		t.Fatal(err)
	}
}
