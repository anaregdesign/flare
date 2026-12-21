package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct"
)

type Config struct {
	Address string
	TLS     *tls.Config
	direct.Config
}

// Load validates all environment settings before performing file I/O.
// The Direct SDK resolves the bearer files while checking the routing policy.
func Load(lookup Lookup) (*Config, error) {
	env := &environment{lookup: lookup}
	route := readRoute(env)
	c := &Config{
		Address: read(env, listenAddr),
		Config: direct.Config{
			Hitch:            sdk.DirectConfig{SeedStores: route.Seeds},
			Keyspace:         read(env, hitchKeyspace),
			Topics:           read(env, topics),
			MetricsTokenFile: read(env, metricsToken),
			ReadCredential:   func(path string) ([]byte, error) { return readFile(path, 4098) },
		},
	}
	serverCert, serverKey := read(env, tlsCert), read(env, tlsKey)
	certPath, keyPath := read(env, hitchCert), read(env, hitchKey)
	caPath, policyPath := read(env, hitchCA), read(env, hitchPolicy)
	if env.err != nil {
		return nil, env.err
	}
	if err := validateTLS(c.Address, serverCert, serverKey); err != nil {
		return nil, err
	}

	if serverCert != "" {
		cert, err := tls.LoadX509KeyPair(serverCert, serverKey)
		if err != nil {
			return nil, fmt.Errorf("cannot load %s and %s", tlsCert.name, tlsKey.name)
		}
		c.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("cannot load %s and %s", hitchCert.name, hitchKey.name)
	}
	ca, err := readFile(caPath, 1<<20)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("cannot load %s", hitchCA.name)
	}
	c.Hitch.Credentials = sdk.Credentials{Certificate: cert, RootCAs: roots}
	c.Policy, err = readFile(policyPath, 1<<20)
	if err != nil {
		return nil, fmt.Errorf("cannot load %s", hitchPolicy.name)
	}
	return c, nil
}

func readFile(path string, limit int64) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	body, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(body)) > limit {
		return nil, errors.New("invalid or oversized file")
	}
	return body, nil
}
