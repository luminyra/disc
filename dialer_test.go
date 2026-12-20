package disc_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/disc"
)

func TestTarget(t *testing.T) {
	for target, want := range map[string]string{"disc:///ward": "ward", "disc:///": "", "disc://x/ward": "", "dns:///ward": "", "disc:///a/b": ""} {
		got, ok := disc.Target(target)
		if got != want || ok != (want != "") {
			t.Error(target, got, ok)
		}
	}
}

func TestDialer(t *testing.T) {
	serve := func(name string) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, name+" "+r.Host) }))
		t.Cleanup(s.Close)
		return s
	}
	a, b := serve("a"), serve("b")
	addr := func(s *httptest.Server) string { return strings.TrimPrefix(s.URL, "http://") }
	// A closed port first: the dial skips it.
	dead, _ := net.Listen("tcp", "127.0.0.1:0")
	deadAddr := dead.Addr().String()
	dead.Close()
	// No snapshot yet: the dial waits until its context ends.
	silent := disc.NewDialer(silence{}, "ward", disc.FollowConfig{})
	defer silent.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := silent.DialContext(ctx, "tcp", "ward:80"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}

	directory := disc.NewStatic()
	dialer := disc.NewDialer(directory, "ward", disc.FollowConfig{})
	defer dialer.Close()
	directory.Set("ward")
	if _, err := dialer.DialContext(t.Context(), "tcp", "ward:80"); !errors.Is(err, disc.ErrNoInstances) {
		t.Fatal(err)
	}

	directory.Set("ward", disc.Instance{ID: "0", Addr: deadAddr}, disc.Instance{ID: "1", Addr: addr(a)}, disc.Instance{ID: "2", Addr: addr(b)})
	// Wait until the dialer has the instances: a dial stops failing with
	// ErrNoInstances.
	eventually(t, func() bool {
		conn, err := dialer.DialContext(t.Context(), "tcp", "ward:80")
		if conn != nil {
			conn.Close()
		}
		return !errors.Is(err, disc.ErrNoInstances)
	})
	client := &http.Client{Transport: &http.Transport{DialContext: dialer.DialContext, DisableKeepAlives: true}}
	seen := map[string]bool{}
	for range 6 {
		res, err := client.Get("http://ward/")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		seen[string(body)] = true
	}
	if !seen["a ward"] || !seen["b ward"] || len(seen) != 2 {
		t.Fatal(seen)
	}

	directory.Set("ward", disc.Instance{ID: "0", Addr: deadAddr})
	// Wait until the dialer drops a and b: every dial fails.
	eventually(t, func() bool {
		conn, err := dialer.DialContext(t.Context(), "tcp", "ward:80")
		if conn != nil {
			conn.Close()
			return false
		}
		return err != nil && strings.Contains(err.Error(), "dialing ward")
	})
	canceled := disc.NewDialer(directory, "ward", disc.FollowConfig{})
	defer canceled.Close()
	canceled.Dial = func(context.Context, string, string) (net.Conn, error) { return nil, context.Canceled }
	ctx, cancel = context.WithCancel(t.Context())
	cancel()
	if _, err := canceled.DialContext(ctx, "tcp", "ward:80"); err == nil {
		t.Fatal("a canceled dial succeeded")
	}
}

// eventually fails t unless ok returns true within a few seconds.
func eventually(t *testing.T, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
	}
}

// silence is a Discoverer that never reports.
type silence struct{}

func (silence) Watch(ctx context.Context, _ string, _ func([]disc.Instance)) error {
	<-ctx.Done()
	return ctx.Err()
}
