package disc

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/resil"
)

// script is a discoverer whose watches play their steps in turn: each step
// delivers its snapshots, then returns its error, or blocks until ctx ends
// when it is the last.
type script struct {
	steps []step
	calls atomic.Int32
}

type step struct {
	snapshots [][]Instance
	err       error
}

func (s *script) Watch(ctx context.Context, _ string, update func([]Instance)) error {
	n := int(s.calls.Add(1))
	if n > len(s.steps) {
		<-ctx.Done()
		return ctx.Err()
	}
	st := s.steps[n-1]
	for _, items := range st.snapshots {
		update(cloneInstances(items))
	}
	return st.err
}

func TestFollow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := []Instance{{ID: "a", Addr: "a:1", Weight: 2}}
		b := []Instance{{ID: "a", Addr: "a:1", Weight: 3}}
		failed := errors.New("watch failed")
		d := &script{steps: []step{
			{[][]Instance{a}, failed},
			{nil, failed},                    // two failures in a row
			{[][]Instance{a, b}, nil},        // same first snapshot is skipped; nil ends the watch
			{[][]Instance{b, b}, failed},     // b again after a restart is skipped, a repeat within one watch is not
			{[][]Instance{nil, nil}, failed}, // an empty list after a restart is a change
		}}
		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()
		var got [][]Instance
		var waits []time.Duration
		var errs []error
		logs := &levels{}
		cfg := FollowConfig{Retry: resil.Retry{Delay: time.Second, Multiplier: 2, MaxDelay: 3 * time.Second}, Logger: slog.New(logs),
			OnError: func(err error) { errs = append(errs, err); waits = append(waits, time.Since(start)) }}
		done := make(chan error)
		go func() {
			done <- Follow(ctx, d, "orders", cfg, func(items []Instance) {
				if len(items) > 0 {
					items[0].Meta = map[string]string{"changed": "by consumer"}
				}
				got = append(got, items)
			})
		}()
		time.Sleep(time.Minute)
		cancel()
		if err := <-done; err != context.Canceled {
			t.Fatal(err)
		}
		for i := range got {
			for j := range got[i] {
				got[i][j].Meta = nil
			}
		}
		if want := [][]Instance{a, b, b, nil, nil}; !reflect.DeepEqual(got, want) {
			t.Fatal(got)
		}
		if want := []time.Duration{0, 1 * time.Second, 3 * time.Second, 4 * time.Second, 5 * time.Second}; !slices.Equal(waits, want) {
			t.Fatal(waits)
		}
		if len(errs) != 5 || errs[0] != failed || errs[2] == nil || errs[2] == failed || len(logs.logs) != 5 || logs.logs[0] != "WARN Discovery watch failed" {
			t.Fatal(errs, logs.logs)
		}
	})
}

func TestFollowDefaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &script{steps: []step{{nil, errors.New("down")}}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go Follow(ctx, d, "orders", FollowConfig{Logger: slog.New(&levels{})}, func([]Instance) {})
		synctest.Wait()
		if d.calls.Load() != 1 {
			t.Fatal(d.calls.Load())
		}
		time.Sleep(resil.Retry{}.Backoff(1) * 2)
		synctest.Wait()
		if d.calls.Load() != 2 {
			t.Fatal(d.calls.Load())
		}
	})
}

func TestSnapshots(t *testing.T) {
	directory := NewStatic(Instance{Service: "orders", Addr: "a:1"})
	var addrs []string
	for items := range Snapshots(t.Context(), directory, "orders", FollowConfig{}) {
		addrs = append(addrs, items[0].Addr)
		if len(addrs) == 2 {
			break
		}
		directory.Set("orders", Instance{Addr: "b:1", Zone: "west"})
	}
	if !slices.Equal(addrs, []string{"a:1", "b:1"}) {
		t.Fatal(addrs)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n := 0
	for range Snapshots(ctx, directory, "orders", FollowConfig{}) {
		n++
		cancel()
	}
	if n != 1 {
		t.Fatal(n)
	}
}

func TestInstance(t *testing.T) {
	a := Instance{ID: "a", Service: "s", Addr: "a:1", Weight: 2, Zone: "west", Meta: map[string]string{"v": "1"}}
	if !a.Equal(a) || a.EffectiveWeight() != 2 || (Instance{}).EffectiveWeight() != 1 {
		t.Fatal(a)
	}
	for _, b := range []Instance{
		{ID: "b", Service: "s", Addr: "a:1", Weight: 2, Zone: "west", Meta: map[string]string{"v": "1"}},
		{ID: "a", Service: "t", Addr: "a:1", Weight: 2, Zone: "west", Meta: map[string]string{"v": "1"}},
		{ID: "a", Service: "s", Addr: "b:1", Weight: 2, Zone: "west", Meta: map[string]string{"v": "1"}},
		{ID: "a", Service: "s", Addr: "a:1", Weight: 3, Zone: "west", Meta: map[string]string{"v": "1"}},
		{ID: "a", Service: "s", Addr: "a:1", Weight: 2, Zone: "east", Meta: map[string]string{"v": "1"}},
		{ID: "a", Service: "s", Addr: "a:1", Weight: 2, Zone: "west", Meta: map[string]string{"v": "2"}},
	} {
		if a.Equal(b) {
			t.Error(b)
		}
	}
}
