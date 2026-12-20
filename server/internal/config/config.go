// Package config reads process settings and secret files before startup.
package config

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/server/internal/broker"
)

type Config struct {
	Address, Cert, Key, Keyspace string
	Hitch                        sdk.DirectConfig
	PolicyDigest                 [sha256.Size]byte
	Topics                       []broker.Topic
	MetricsToken                 string
}

func Load() (*Config, error) {
	c := &Config{
		Address:  os.Getenv("WHISTLE_LISTEN_ADDR"),
		Cert:     os.Getenv("WHISTLE_TLS_CERT_FILE"),
		Key:      os.Getenv("WHISTLE_TLS_KEY_FILE"),
		Keyspace: os.Getenv("WHISTLE_HITCH_KEYSPACE"),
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
	principal, err := coordinator(cert)
	if err != nil {
		return nil, err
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
	policy, err := manifest(raw, c.Keyspace, principal)
	if err != nil {
		return nil, fmt.Errorf("WHISTLE_HITCH_POLICY_FILE: %w", err)
	}
	c.PolicyDigest = policy.digest
	used := make(credentials)
	if path := os.Getenv("WHISTLE_METRICS_TOKEN_FILE"); path != "" {
		c.MetricsToken, err = used.read(path)
		if err != nil {
			return nil, fmt.Errorf("WHISTLE_METRICS_TOKEN_FILE: %w", err)
		}
	}
	c.Topics, err = routes(os.Getenv("WHISTLE_TOPICS"), policy.topics, principal, used)
	if err != nil {
		return nil, fmt.Errorf("WHISTLE_TOPICS: %w", err)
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

var coordinatorURI = regexp.MustCompile(`^hitch://coordinator/([A-Za-z0-9][A-Za-z0-9._-]{0,127})$`)

// Match the single Hitch URI used by the SDK, never a configured alias or CN.
func coordinator(cert tls.Certificate) (string, error) {
	if len(cert.Certificate) == 0 {
		return "", errors.New("missing Hitch leaf certificate")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil || leaf.IsCA {
		return "", errors.New("invalid Hitch leaf certificate")
	}
	var principal string
	for _, uri := range leaf.URIs {
		if uri.Scheme != "hitch" {
			continue
		}
		match := coordinatorURI.FindStringSubmatch(uri.String())
		if match == nil || principal != "" {
			return "", errors.New("expected a single Hitch coordinator URI SAN")
		}
		principal = match[1]
	}
	if principal == "" {
		return "", errors.New("missing Hitch coordinator URI SAN")
	}
	return principal, nil
}
