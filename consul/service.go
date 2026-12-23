package consul

import (
	"errors"
	"fmt"
	"log/slog"
	"net"

	"github.com/luminyra/disc"
	"github.com/luminyra/veto"
)

// ServiceConfig joins a service to Consul: Join registers the service at
// Address while it is ready, and resolves the disc:///name targets of the
// services it calls through the same agent. Its tags let
// github.com/luminyra/conf and TOML or JSON decoders fill it; nest it in a
// service's configuration under toml:"discovery" env:"DISCOVERY" to read
// DISCOVERY_ENABLED, DISCOVERY_ADDRESS, DISCOVERY_CONSUL_ADDR and the
// others, with the program's prefix when it has one.
type ServiceConfig struct {
	// Enabled joins Consul. Off, the service registers nowhere and the
	// addresses it calls must be plain host:port targets.
	Enabled bool `toml:"enabled" json:"enabled" env:"ENABLED" usage:"register in Consul and resolve disc:/// targets through it"`
	// Consul is the local agent.
	Consul Config `toml:"consul" json:"consul" env:"CONSUL"`
	// Name is the name the service registers under. Empty keeps the name
	// that the program passes to Join.
	Name string `toml:"name" json:"name" env:"NAME" usage:"name to register under; empty for the program's"`
	// Address is the host:port at which the other services reach this
	// one, usually its gRPC listener. Empty registers nothing: the service
	// only discovers others.
	Address string `toml:"address" json:"address" env:"ADDRESS" usage:"host:port the other services reach this one at; empty to register nothing"`
	// Zone is the locality the instance registers with, for balancers that
	// prefer nearby endpoints.
	Zone string `toml:"zone" json:"zone" env:"ZONE" usage:"locality of the instance, such as an availability zone"`
	// Announce bounds each registration and withdrawal.
	Announce disc.AnnouncerConfig `toml:"announce" json:"announce" env:"ANNOUNCE"`
}

// Validate reports an address that other services cannot dial, named by
// its key, when Enabled; conf validates Consul and Announce on their own. A
// disabled configuration is valid whatever it holds.
func (cfg ServiceConfig) Validate() error {
	if !cfg.Enabled || cfg.Address == "" {
		return nil
	}
	return veto.Field("address", cfg.Address, reachable)
}

// reachable accepts a host:port that names one host.
func reachable(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || port == "" {
		return veto.Fail("ADDRESS", "must be host:port")
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return veto.Fail("ADDRESS", "must name a reachable host, not a wildcard")
	}
	return nil
}

// Join returns the agent of cfg as a discoverer and, when cfg.Address is
// set, an announcer that registers the service under cfg.Name, or name when
// that is empty, while the service is ready. Add the announcer last with
// srv.Serve, so that the registration is withdrawn before the service
// drains, and give the lifecycle a WithdrawTimeout of cfg.Announce.Timeout.
// Pass the discoverer to the connections of the services it calls, such as
// trans/rpc.ClientOptions.Discoverer, so that a disc:///ward target
// follows the instances of ward that pass their checks.
//
// Join returns nil and nil without an error when cfg is not Enabled: the
// service then neither registers nor resolves disc:/// targets. meta is
// registered with the instance; logger, when not nil, receives the agent's
// and the announcer's errors.
func Join(cfg ServiceConfig, name string, meta map[string]string, logger *slog.Logger) (disc.Discoverer, *disc.Announcer, error) {
	if !cfg.Enabled {
		return nil, nil, nil
	}
	if err := errors.Join(cfg.Validate(), cfg.Announce.Validate()); err != nil {
		return nil, nil, fmt.Errorf("consul: %w", err)
	}
	if logger != nil {
		cfg.Consul.Logger = logger
		cfg.Announce.Logger = logger
	}
	agent, err := New(cfg.Consul)
	if err != nil {
		return nil, nil, err
	}
	if cfg.Address == "" {
		return agent, nil, nil
	}
	if cfg.Name != "" {
		name = cfg.Name
	}
	if name == "" {
		return nil, nil, errors.New("consul: a service name is required to register")
	}
	inst := disc.Instance{Service: name, Addr: cfg.Address, Zone: cfg.Zone, Meta: meta}
	return agent, disc.NewAnnouncer(agent, inst, cfg.Announce), nil
}
