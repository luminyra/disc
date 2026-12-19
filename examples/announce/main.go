// Command announce registers an order service when srv reports readiness and
// observes its withdrawal before shutdown finishes.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"

	"github.com/luminyra/disc"
	"github.com/luminyra/srv"
)

// localRegistry uses a Static directory to demonstrate a single instance.
// Production deployments supply a Consul registrar here.
type localRegistry struct{ directory *disc.Static }

// Register publishes the example instance in the static directory.
func (r localRegistry) Register(_ context.Context, inst disc.Instance) (disc.Registration, error) {
	r.directory.Set(inst.Service, inst)
	return registration{r.directory, inst.Service}, nil
}

type registration struct {
	directory *disc.Static
	service   string
}

// Deregister withdraws the instance from the directory.
func (r registration) Deregister(context.Context) error { r.directory.Set(r.service); return nil }

// Done returns nil because the in-process registration never expires.
func (registration) Done() <-chan struct{} { return nil }

// Err returns nil for the lifetime of this in-process registration.
func (registration) Err() error { return nil }

func run(out io.Writer, addr string, lifecycle srv.Config) error {
	const service = "orders.v1.OrderService"
	directory := disc.NewStatic()
	lifecycle.Logger = slog.New(slog.DiscardHandler)
	app, err := srv.New(lifecycle)
	if err != nil {
		return err
	}
	announcer := disc.NewAnnouncer(localRegistry{directory}, disc.Instance{Service: service, Addr: addr}, disc.AnnouncerConfig{})
	app.Add(srv.Serve("announce", announcer))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan error, 1)
	first := true
	directory.Watch(ctx, service, func(instances []disc.Instance) {
		switch {
		case first:
			first = false
			go func() {
				err := app.Run(ctx)
				stopped <- err
				if err != nil {
					cancel()
				}
			}()
		case len(instances) > 0:
			fmt.Fprintln(out, "registered", instances[0].Addr)
			app.Stop()
		default:
			fmt.Fprintln(out, "withdrawn", service)
			cancel()
		}
	})
	return <-stopped
}

func main() {
	if err := run(os.Stdout, "orders:9090", srv.Config{}); err != nil {
		log.Fatal(err)
	}
}
