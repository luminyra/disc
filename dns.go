package disc

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/fp"
)

// DNSConfig controls discovery via A/AAAA or SRV lookups.
type DNSConfig struct {
	// Host maps the protobuf service name to its DNS name. It is required.
	Host func(service string) string
	// Port is the endpoint port in A/AAAA mode. It defaults to "9090".
	Port string
	// SRV selects _grpc._tcp SRV records, which supply their own ports.
	SRV bool
	// Interval is the time between lookups. The default is 15 seconds.
	Interval time.Duration
	// Resolver defaults to net.DefaultResolver.
	Resolver *net.Resolver
	// Logger receives resolution errors: the first failed lookup and every
	// tenth consecutive one at Warn, the others at Debug, and the recovery
	// at Info.
	Logger *slog.Logger
}

// dnsWarnEvery is how many consecutive failed lookups pass between Warn records.
const dnsWarnEvery = 10

// DNS discovers service endpoints by polling DNS.
type DNS struct {
	cfg      DNSConfig
	resolver interface {
		LookupHost(context.Context, string) ([]string, error)
		LookupSRV(context.Context, string, string, string) (string, []*net.SRV, error)
	}
}

// NewDNS constructs a discoverer without making a DNS query.
func NewDNS(cfg DNSConfig) *DNS {
	cfg.Port = cmp.Or(cfg.Port, "9090")
	if cfg.Interval <= 0 {
		cfg.Interval = 15 * time.Second
	}
	cfg.Resolver = cmp.Or(cfg.Resolver, net.DefaultResolver)
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	return &DNS{cfg: cfg, resolver: cfg.Resolver}
}

// Watch publishes address-sorted snapshots. Transient lookup errors preserve
// the last snapshot. A lookup that finds no records, such as an NXDOMAIN
// answer for a headless Service scaled to zero, publishes an empty list.
func (d *DNS) Watch(ctx context.Context, service string, update func([]Instance)) error {
	if d.cfg.Host == nil {
		return errors.New("disc: DNS requires a host mapping")
	}
	host := d.cfg.Host(service)
	if host == "" {
		return errors.New("disc: DNS mapped service to an empty host")
	}
	var last fp.Option[[]string]
	failures := 0
	for ctx.Err() == nil {
		addrs, err := d.addresses(ctx, host)
		if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && dnsErr.IsNotFound {
			addrs, err = nil, nil
		}
		if err != nil && ctx.Err() != nil {
			break
		}
		if err != nil {
			failures++
			level := slog.LevelDebug
			if failures%dnsWarnEvery == 1 {
				level = slog.LevelWarn
			}
			d.cfg.Logger.Log(ctx, level, "DNS lookup failed", "host", host, "failures", failures, "err", err)
		} else {
			if failures > 0 {
				d.cfg.Logger.InfoContext(ctx, "DNS lookup recovered", "host", host, "failures", failures)
				failures = 0
			}
			addrs = coll.Uniq(addrs)
			slices.Sort(addrs)
			if previous, ok := last.Get(); !ok || !slices.Equal(previous, addrs) {
				update(coll.Map(addrs, func(addr string) Instance {
					return Instance{ID: addr, Service: service, Addr: addr}
				}))
				last = fp.Some(addrs)
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(d.cfg.Interval):
		}
	}
	return ctx.Err()
}

func (d *DNS) addresses(ctx context.Context, host string) ([]string, error) {
	if d.cfg.SRV {
		_, records, err := d.resolver.LookupSRV(ctx, "grpc", "tcp", host)
		if err != nil {
			return nil, err
		}
		addrs := coll.From(records).FilterMap(func(record *net.SRV) (string, bool) {
			if record.Target == "." {
				return "", false
			}
			return net.JoinHostPort(strings.TrimSuffix(record.Target, "."), strconv.Itoa(int(record.Port))), true
		})
		return slices.Collect(addrs.Iter()), nil
	}
	hosts, err := d.resolver.LookupHost(ctx, host)
	if err != nil {
		return nil, err
	}
	addrs := coll.From(hosts).Map(func(host string) string { return net.JoinHostPort(host, d.cfg.Port) })
	return slices.Collect(addrs.Iter()), nil
}
