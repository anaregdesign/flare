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

type Product struct {
	ClientCAFile string
	ClientCAs    *x509.CertPool
	direct.Config
}

type Config struct {
	Address, HealthAddress string
	TLS                    *tls.Config
	Product
}

// Load validates all environment settings before performing file I/O.
// The Direct SDK resolves outbound Push credentials while checking the routing policy.
func Load(lookup Lookup) (*Config, error) {
	if lookup == nil {
		return nil, errors.New("missing Whistle environment lookup")
	}
	env := &environment{lookup: lookup}
	address, serverCert, serverKey := read(env, listenAddr), read(env, tlsCert), read(env, tlsKey)
	health := read(env, healthAddr)
	product, err := loadProduct(env)
	if err != nil {
		return nil, err
	}
	pair, err := tls.LoadX509KeyPair(serverCert, serverKey)
	if err != nil {
		return nil, fmt.Errorf("cannot load %s and %s", tlsCert.name, tlsKey.name)
	}
	// The listener may widen its trust store without changing product roots.
	return &Config{Address: address, HealthAddress: health, Product: product, TLS: &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: product.ClientCAs.Clone(),
	}}, nil
}

// LoadProduct deliberately never queries listener settings.
func LoadProduct(lookup Lookup) (Product, error) {
	if lookup == nil {
		return Product{}, errors.New("missing Whistle environment lookup")
	}
	return loadProduct(&environment{lookup: lookup})
}

func loadProduct(env *environment) (Product, error) {
	route := readRoute(env)
	c := Product{
		ClientCAFile: read(env, tlsClientCA),
		Config: direct.Config{
			Hitch:      sdk.DirectConfig{SeedStores: route.Seeds},
			Namespaces: read(env, namespaces), ConsumerID: read(env, consumerID),
			NamespaceBudget: read(env, namespaceBudget), ScopeBudget: read(env, scopeBudget), MetadataBytes: read(env, metadataBytes),
			MetricsClientURIs: read(env, tlsMetricsClientURIs),
			ReadCredential:    func(path string) ([]byte, error) { return readFile(path, 4098) },
		},
	}
	file := read(env, namespacesFile)
	certPath, keyPath := read(env, hitchCert), read(env, hitchKey)
	caPath, policyPath := read(env, hitchCA), read(env, hitchPolicy)
	if env.err != nil {
		return Product{}, env.err
	}
	if (c.Namespaces == nil) == (file == "") {
		return Product{}, errors.New("exactly one of WHISTLE_NAMESPACES and WHISTLE_NAMESPACES_FILE is required")
	}
	if file != "" {
		data, err := readFile(file, int64(c.MetadataBytes))
		if err != nil {
			return Product{}, errors.New("cannot load WHISTLE_NAMESPACES_FILE")
		}
		c.Namespaces, err = direct.ParseNamespaces(string(data))
		if err != nil {
			return Product{}, errors.New("invalid WHISTLE_NAMESPACES_FILE")
		}
	}
	clients, err := loadCAs(c.ClientCAFile, tlsClientCA.name)
	if err != nil {
		return Product{}, err
	}
	c.ClientCAs = clients
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return Product{}, fmt.Errorf("cannot load %s and %s", hitchCert.name, hitchKey.name)
	}
	roots, err := loadCAs(caPath, hitchCA.name)
	if err != nil {
		return Product{}, err
	}
	c.Hitch.Credentials = sdk.Credentials{Certificate: cert, RootCAs: roots}
	c.Policy, err = readFile(policyPath, int64(c.MetadataBytes))
	if err != nil {
		return Product{}, fmt.Errorf("cannot load %s", hitchPolicy.name)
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
