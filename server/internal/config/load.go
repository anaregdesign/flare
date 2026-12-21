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
// The Direct SDK resolves outbound Push credentials while checking the routing policy.
func Load(lookup Lookup) (*Config, error) {
	env := &environment{lookup: lookup}
	route := readRoute(env)
	c := &Config{
		Address: read(env, listenAddr),
		Config: direct.Config{
			Hitch:             sdk.DirectConfig{SeedStores: route.Seeds},
			Keyspace:          read(env, hitchKeyspace),
			Topics:            read(env, topics),
			MetricsClientURIs: read(env, tlsMetricsClientURIs),
			ReadCredential:    func(path string) ([]byte, error) { return readFile(path, 4098) },
		},
	}
	serverCert, serverKey := read(env, tlsCert), read(env, tlsKey)
	clientCAPath := read(env, tlsClientCA)
	certPath, keyPath := read(env, hitchCert), read(env, hitchKey)
	caPath, policyPath := read(env, hitchCA), read(env, hitchPolicy)
	if env.err != nil {
		return nil, env.err
	}
	serverPair, err := tls.LoadX509KeyPair(serverCert, serverKey)
	if err != nil {
		return nil, fmt.Errorf("cannot load %s and %s", tlsCert.name, tlsKey.name)
	}
	clients, err := loadCAs(clientCAPath, tlsClientCA.name)
	if err != nil {
		return nil, err
	}
	// Probes allow no certificate. RPCs and metrics require a verified URI.
	c.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverPair},
		ClientAuth: tls.VerifyClientCertIfGiven, ClientCAs: clients,
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("cannot load %s and %s", hitchCert.name, hitchKey.name)
	}
	roots, err := loadCAs(caPath, hitchCA.name)
	if err != nil {
		return nil, err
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

func loadCAs(path, name string) (*x509.CertPool, error) {
	ca, err := readFile(path, 1<<20)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("cannot load %s", name)
	}
	return roots, nil
}
