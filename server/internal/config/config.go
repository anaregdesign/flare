// Package config reads process settings and secret files before startup.
package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct"
)

type Config struct {
	Address, Cert, Key string
	direct.Config
}

func Load() (*Config, error) {
	c := &Config{
		Address: os.Getenv("WHISTLE_LISTEN_ADDR"),
		Cert:    os.Getenv("WHISTLE_TLS_CERT_FILE"),
		Key:     os.Getenv("WHISTLE_TLS_KEY_FILE"),
		Config: direct.Config{
			Keyspace:         os.Getenv("WHISTLE_HITCH_KEYSPACE"),
			Topics:           os.Getenv("WHISTLE_TOPICS"),
			MetricsTokenFile: os.Getenv("WHISTLE_METRICS_TOKEN_FILE"),
			ReadCredential:   func(path string) ([]byte, error) { return readFile(path, 4098) },
		},
	}
	if c.Address == "" {
		c.Address = "127.0.0.1:8080"
	}
	if c.Keyspace == "" {
		c.Keyspace = "whistle"
	}
	host, port, err := net.SplitHostPort(c.Address)
	_, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || (c.Cert == "") != (c.Key == "") || c.Cert == "" && !net.ParseIP(host).IsLoopback() {
		return nil, errors.New("WHISTLE_LISTEN_ADDR requires a numeric port and TLS outside literal loopback")
	}
	if !sdk.ValidKeyspace(c.Keyspace) {
		return nil, errors.New("invalid WHISTLE_HITCH_KEYSPACE")
	}
	c.Hitch.SeedStores, err = seedStores(os.Getenv("WHISTLE_HITCH_SEEDS"))
	if err != nil {
		return nil, fmt.Errorf("WHISTLE_HITCH_SEEDS: %w", err)
	}
	cert, err := tls.LoadX509KeyPair(os.Getenv("WHISTLE_HITCH_CERT_FILE"), os.Getenv("WHISTLE_HITCH_KEY_FILE"))
	if err != nil {
		return nil, fmt.Errorf("Hitch client certificate: %w", err)
	}
	ca, err := readFile(os.Getenv("WHISTLE_HITCH_CA_FILE"), 1<<20)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("cannot load WHISTLE_HITCH_CA_FILE")
	}
	c.Hitch.Credentials = sdk.Credentials{Certificate: cert, RootCAs: roots}
	raw, err := readFile(os.Getenv("WHISTLE_HITCH_POLICY_FILE"), 1<<20)
	if err != nil {
		return nil, errors.New("cannot load WHISTLE_HITCH_POLICY_FILE")
	}
	c.Policy = raw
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

func seedStores(raw string) ([]sdk.SeedStore, error) {
	values := strings.Split(raw, ",")
	if len(values) != 3 {
		return nil, errors.New("expected three id=https://host:port entries")
	}
	var seeds []sdk.SeedStore
	ids, origins := map[uint64]bool{}, map[string]bool{}
	for _, value := range values {
		id, origin, ok := strings.Cut(value, "=")
		n, err := strconv.ParseUint(id, 10, 64)
		if !ok || err != nil || n == 0 || ids[n] || strconv.FormatUint(n, 10) != id {
			return nil, errors.New("expected distinct positive Store IDs")
		}
		u, err := url.Parse(origin)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
			u.Path != "" || strings.ContainsAny(origin, "?#") || strings.HasSuffix(u.Host, ":") {
			return nil, errors.New("expected HTTPS origins without user info, path, query or fragment")
		}
		port := uint64(443)
		if u.Port() != "" {
			port, err = strconv.ParseUint(u.Port(), 10, 16)
			if err != nil || port == 0 {
				return nil, errors.New("invalid Store port")
			}
		}
		endpoint := net.JoinHostPort(strings.ToLower(u.Hostname()), strconv.FormatUint(port, 10))
		if origins[endpoint] {
			return nil, errors.New("expected distinct Store origins")
		}
		ids[n], origins[endpoint] = true, true
		seeds = append(seeds, sdk.SeedStore{StoreID: n, Origin: origin})
	}
	return seeds, nil
}
