package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"maps"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/sdk"
)

func write(t *testing.T, body []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "value")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func identity(t *testing.T, names ...string) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	for _, name := range names {
		u, err := url.Parse(name)
		if err != nil {
			t.Fatal(err)
		}
		cert.URIs = append(cert.URIs, u)
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return write(t, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		write(t, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: private}))
}

type serverSettings map[string]string

func (s serverSettings) lookup(name string) (string, bool) {
	v, ok := s[name]
	return v, ok
}

func serverFixture(t *testing.T) serverSettings {
	t.Helper()
	cert, key := identity(t, "hitch://coordinator/whistle-fixture")
	return serverSettings{
		"WHISTLE_TLS_CERT_FILE":      cert,
		"WHISTLE_TLS_KEY_FILE":       key,
		"WHISTLE_TLS_CLIENT_CA_FILE": cert,
		"WHISTLE_HITCH_SEEDS":        "1=https://one:8443,2=https://two:8443,3=https://three:8443",
		"WHISTLE_HITCH_CA_FILE":      cert,
		"WHISTLE_HITCH_CERT_FILE":    cert,
		"WHISTLE_HITCH_KEY_FILE":     key,
		"WHISTLE_HITCH_POLICY_FILE":  write(t, []byte("[]")),
		"WHISTLE_NAMESPACES":         `[{"name":"flint","topics":[{}]}]`,
	}
}

func TestLoad(t *testing.T) {
	values := serverFixture(t)
	// The host lookup is the only source, even when the process environment
	// disagrees or sibling products use a different Hitch mode.
	t.Setenv("WHISTLE_HITCH_MODE", "gateway")
	values["FLASHLIGHT_HITCH_ENDPOINT"] = "https://gateway:8443"
	values["SEARCHLIGHT_HITCH_MODE"] = "gateway"
	c, err := Load(values.lookup)
	if err != nil {
		t.Fatal(err)
	}
	client, err := sdk.NewDirectClient(c.Hitch)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if len(c.MetricsClientURIs) != 0 || c.TLS == nil || c.TLS.ClientAuth != tls.RequireAndVerifyClientCert || c.TLS.ClientCAs == nil || c.HealthAddress != "" || c.Address != "127.0.0.1:8080" || c.Keyspaces()[0] != "whistle.flint" || string(c.Policy) != "[]" {
		t.Fatal("unexpected defaults or routes")
	}
	if got, err := c.ReadCredential(write(t, []byte("secret"))); err != nil || string(got) != "secret" {
		t.Fatal("credential lookup")
	}
	values["WHISTLE_LISTEN_ADDR"] = ":8080"
	values["WHISTLE_HEALTH_ADDR"] = ":8081"
	values["WHISTLE_TLS_CERT_FILE"] = values["WHISTLE_HITCH_CERT_FILE"]
	values["WHISTLE_TLS_KEY_FILE"] = values["WHISTLE_HITCH_KEY_FILE"]
	values["WHISTLE_HITCH_MODE"] = "direct"
	values["WHISTLE_NAMESPACES"] = `[{"name":"jobs","topics":[{}]}]`
	values["WHISTLE_TLS_METRICS_CLIENT_URIS"] = `["spiffe://whistle.test/metrics"]`
	c, err = Load(values.lookup)
	if err != nil {
		t.Fatal(err)
	}
	if c.TLS == nil || c.TLS.MinVersion != tls.VersionTLS13 || len(c.TLS.Certificates) != 1 ||
		c.HealthAddress != ":8081" || c.Address != ":8080" || c.Keyspaces()[0] != "whistle.jobs" || len(c.MetricsClientURIs) != 1 || c.MetricsClientURIs[0] != "spiffe://whistle.test/metrics" {
		t.Fatal("missing TLS, listener, Keyspace or metrics settings")
	}
}

func TestLoadRejectsMissingAndEmpty(t *testing.T) {
	fixture := serverFixture(t)
	// Complete minimal settings are required, including both mounted
	// credentials. A missing setting must be reported before opening files.
	for name := range fixture {
		values := maps.Clone(fixture)
		values["WHISTLE_HITCH_CERT_FILE"] = "/unavailable"
		delete(values, name)
		if _, err := Load(values.lookup); err == nil || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "required") {
			t.Errorf("%s absent, got %v", name, err)
		}
	}
	for _, setting := range catalog {
		for _, raw := range []string{"", " \t"} {
			values := maps.Clone(fixture)
			values[setting.name] = raw
			if _, err := Load(values.lookup); err == nil || !strings.Contains(err.Error(), setting.name) {
				t.Errorf("empty %s, got %v", setting.name, err)
			}
		}
	}
}

func TestLoadRejectsInvalid(t *testing.T) {
	fixture := serverFixture(t)
	for name, values := range map[string][]string{
		"WHISTLE_HITCH_SEEDS":       {"1=https://a,2=https://b:443,3=https://c:443", "1=https://a:8443,2=https://b:8443,3=https://c:8443?q=x"},
		"WHISTLE_HITCH_CA_FILE":     {fixture["WHISTLE_HITCH_KEY_FILE"]},
		"WHISTLE_HITCH_KEY_FILE":    {fixture["WHISTLE_HITCH_CERT_FILE"], "/sensitive-path"},
		"WHISTLE_HITCH_POLICY_FILE": {"/sensitive-path"},
		"WHISTLE_HITCH_MODE":        {"gateway", "unknown"},
		"WHISTLE_HITCH_ENDPOINT":    {"https://gateway:8443"},

		"WHISTLE_NAMESPACES":              {"null", "[]", "{}", "[{}] sensitive-path"},
		"WHISTLE_HEALTH_ADDR":             {"127.0.0.1:0"},
		"WHISTLE_LISTEN_ADDR":             {"127.0.0.1:abc", "127.0.0.1:0", "127.0.0.1:65536"},
		"WHISTLE_TLS_CERT_FILE":           {fixture["WHISTLE_HITCH_KEY_FILE"]},
		"WHISTLE_TLS_KEY_FILE":            {fixture["WHISTLE_HITCH_CERT_FILE"]},
		"WHISTLE_TLS_CLIENT_CA_FILE":      {fixture["WHISTLE_HITCH_KEY_FILE"], "/sensitive-path", write(t, make([]byte, 1<<20+1))},
		"WHISTLE_TLS_METRICS_CLIENT_URIS": {"null", "{}", "sensitive-path", `["relative"]`, `["spiffe://test/a","spiffe://test/a"]`},
	} {
		for _, value := range values {
			t.Run(name, func(t *testing.T) {
				input := maps.Clone(fixture)
				input[name] = value
				if _, err := Load(input.lookup); err == nil || strings.Contains(err.Error(), "sensitive-path") {
					t.Errorf("expected a redacted error, got %v", err)
				}
			})
		}
	}
}

func TestServerCertificateBeforeRuntime(t *testing.T) {
	fixture := serverFixture(t)
	fixture["WHISTLE_TLS_CERT_FILE"] = fixture["WHISTLE_HITCH_CERT_FILE"]
	fixture["WHISTLE_TLS_KEY_FILE"] = "/sensitive-path"
	_, err := Load(fixture.lookup)
	if err == nil || !strings.Contains(err.Error(), "WHISTLE_TLS_KEY_FILE") || strings.Contains(err.Error(), "sensitive-path") {
		t.Fatalf("expected a redacted Server certificate error, got %v", err)
	}
}
