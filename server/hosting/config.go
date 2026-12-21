// Package hosting serves Whistle with a host-owned HTTPS listener. Load
// resolves product settings. Open starts neither a listener nor workers.
package hosting

import (
	"crypto/tls"

	"github.com/anaregdesign/whistle/server/internal/config"
)

// Config is a validated snapshot of the host's product settings. Open also
// checks Topic grants, Push credentials and the live Hitch policy.
type Config struct {
	product config.Product
}

// ClientCAFile returns the path to Whistle's client CA bundle. A shared
// listener may include additional issuers. The product keeps its own roots.
func (c Config) ClientCAFile() string { return c.product.ClientCAFile }

// Keyspaces returns the dedicated Hitch Keyspace for collision checks.
func (c Config) Keyspaces() []string { return []string{c.product.Keyspace} }

// Load reads WHISTLE_* product settings and mounted files. It ignores
// WHISTLE_LISTEN_ADDR, WHISTLE_TLS_CERT_FILE and WHISTLE_TLS_KEY_FILE.
func Load(lookup func(string) (string, bool)) (Config, error) {
	p, err := config.LoadProduct(lookup)
	return Config{product: p}, err
}

// ServerConfig includes the standalone listener settings. Its TLS policy
// permits certificate-free probes. The Handler and Metrics still require mTLS.
type ServerConfig struct {
	Config
	Address string
	TLS     *tls.Config
}

// LoadServer loads the same product settings as Load plus the standalone
// listener. It validates all environment values before reading files.
func LoadServer(lookup func(string) (string, bool)) (ServerConfig, error) {
	c, err := config.Load(lookup)
	if err != nil {
		return ServerConfig{}, err
	}
	return ServerConfig{Config: Config{product: c.Product}, Address: c.Address, TLS: c.TLS}, nil
}
