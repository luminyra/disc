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
	"github.com/luminyra/resil"
	"github.com/luminyra/veto"
)

// DNSConfig controls discovery via A/AAAA or SRV lookups. Its tags let
// github.com/luminyra/conf and TOML or JSON decoders fill Port, SRV,
// SRVName and Interval; nest it in a service's configuration under
// env:"DNS" to read DNS_PORT, DNS_SRV, DNS_SRV_NAME and DNS_INTERVAL. Host,
// Resolver and Logger are set in code.
type DNSConfig struct {
	// Host maps the protobuf service name to its DNS name. It is required.
	Host func(service string) string `toml:"-" json:"-"`
	// Port is the endpoint port in A/AAAA mode. It defaults to "9090".
	Port string `toml:"port" json:"port" env:"PORT" default:"9090" usage:"endpoint port in A/AAAA mode"`
	// SRV selects _<SRVName>._tcp SRV records, which supply their own ports
	// and weights.
	SRV bool `toml:"srv" json:"srv" env:"SRV" usage:"look up _<srv_name>._tcp SRV records, which carry the ports"`
	// SRVName is the service label of SRV queries, which Kubernetes takes
	// from the port name, such as "http" for _http._tcp. It defaults to
	// "grpc".
	SRVName string `toml:"srv_name" json:"srv_name" env:"SRV_NAME" default:"grpc" usage:"service label of SRV queries, the Kubernetes port name"`
	// Interval is the time between lookups. The default is 15 seconds.
	Interval time.Duration `toml:"interval" json:"interval" env:"INTERVAL" default:"15s" usage:"time between DNS lookups"`
	// Resolver defaults to net.DefaultResolver.
	Resolver *net.Resolver `toml:"-" json:"-"`
	// Logger receives resolution errors: the first failed lookup and every
	// tenth consecutive one at Warn, the others at Debug, and the recovery
	// at Info.
	Logger *slog.Logger `toml:"-" json:"-"`
}

// Validate reports a port that is not a number from 1 to 65535, an SRV
// name with characters other than letters, digits and hyphens, or a
// negative interval, each named by its key, so that conf reports them as
// fields such as dns.port. A missing Host is left to Watch.
func (cfg DNSConfig) Validate() error {
	return veto.All(
		veto.Field("port", cfg.Port, validPort),
		veto.Field("srv_name", cfg.SRVName, validSRVName),
		veto.Field("interval", cfg.Interval, veto.Min[time.Duration](0)),
	)
}

var (
	validPort = veto.NewRule("PORT", "must be a number from 1 to 65535", func(s string) bool {
		n, err := strconv.ParseUint(s, 10, 16)
		return s == "" || err == nil && n > 0
	})
	validSRVName = veto.NewRule("SRV_NAME", "must contain only letters, digits and hyphens", func(s string) bool {
		return !strings.ContainsFunc(s, func(r rune) bool {
			return !('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || r == '-')
		})
	})
)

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
	cfg.SRVName = cmp.Or(cfg.SRVName, "grpc")
	if cfg.Interval <= 0 {
		cfg.Interval = 15 * time.Second
	}
	cfg.Resolver = cmp.Or(cfg.Resolver, net.DefaultResolver)
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	return &DNS{cfg: cfg, resolver: cfg.Resolver}
}

// Watch publishes address-sorted snapshots. SRV records set each
// instance's Weight; every target is used, whatever its priority. Transient lookup errors preserve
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
	var last fp.Option[[]Instance]
	failures := 0
	for ctx.Err() == nil {
		items, err := d.instances(ctx, service, host)
		if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && dnsErr.IsNotFound {
			items, err = nil, nil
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
			if previous, ok := last.Get(); !ok || !slices.EqualFunc(previous, items, Instance.Equal) {
				last = fp.Some(items)
				update(slices.Clone(items))
			}
		}
		resil.Sleep(ctx, d.cfg.Interval)
	}
	return ctx.Err()
}

// instances returns the endpoints found for host, sorted by address and
// without duplicates. An SRV target listed more than once keeps its largest
// weight.
func (d *DNS) instances(ctx context.Context, service, host string) ([]Instance, error) {
	var items []Instance
	if d.cfg.SRV {
		_, records, err := d.resolver.LookupSRV(ctx, d.cfg.SRVName, "tcp", host)
		if err != nil {
			return nil, err
		}
		items = slices.Collect(coll.From(records).FilterMap(func(record *net.SRV) (Instance, bool) {
			if record.Target == "." {
				return Instance{}, false
			}
			addr := net.JoinHostPort(strings.TrimSuffix(record.Target, "."), strconv.Itoa(int(record.Port)))
			return Instance{ID: addr, Service: service, Addr: addr, Weight: uint32(record.Weight)}, true
		}).Iter())
	} else {
		hosts, err := d.resolver.LookupHost(ctx, host)
		if err != nil {
			return nil, err
		}
		items = coll.Map(hosts, func(host string) Instance {
			addr := net.JoinHostPort(host, d.cfg.Port)
			return Instance{ID: addr, Service: service, Addr: addr}
		})
	}
	// Sort duplicates heaviest first, so that Compact keeps the largest weight.
	slices.SortFunc(items, func(a, b Instance) int {
		return cmp.Or(strings.Compare(a.Addr, b.Addr), cmp.Compare(b.Weight, a.Weight))
	})
	return slices.CompactFunc(items, func(a, b Instance) bool { return a.Addr == b.Addr }), nil
}
