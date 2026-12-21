package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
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

func TestLoad(t *testing.T) {
	cert, key := identity(t, "hitch://coordinator/whistle-fixture")
	topics := "[{}]"
	env := map[string]string{
		"WHISTLE_METRICS_TOKEN_FILE": "",
		"WHISTLE_HITCH_SEEDS":        "1=https://one:8443,2=https://two:8443,3=https://three:8443",
		"WHISTLE_HITCH_CA_FILE":      cert, "WHISTLE_HITCH_CERT_FILE": cert, "WHISTLE_HITCH_KEY_FILE": key,
		"WHISTLE_HITCH_POLICY_FILE": write(t, []byte("[]")), "WHISTLE_TOPICS": topics,
		"WHISTLE_HITCH_KEYSPACE": "", "WHISTLE_LISTEN_ADDR": "",
		"WHISTLE_TLS_CERT_FILE": "", "WHISTLE_TLS_KEY_FILE": "",
	}
	for name, value := range env {
		t.Setenv(name, value)
	}
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	client, err := sdk.NewDirectClient(c.Hitch)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if c.MetricsTokenFile != "" || c.Address != "127.0.0.1:8080" || c.Keyspace != "whistle" || c.Topics != topics || len(c.Policy) == 0 {
		t.Fatal("unexpected defaults or routes")
	}
	if got, err := c.ReadCredential(write(t, []byte("secret"))); err != nil || string(got) != "secret" {
		t.Fatal("credential lookup")
	}
	for name, value := range map[string]string{
		"WHISTLE_HITCH_SEEDS": "", "WHISTLE_HITCH_CA_FILE": key, "WHISTLE_HITCH_KEY_FILE": cert,
		"WHISTLE_HITCH_POLICY_FILE": "", "WHISTLE_HITCH_KEYSPACE": "invalid name",
		"WHISTLE_LISTEN_ADDR": "0.0.0.0:8080", "WHISTLE_TLS_CERT_FILE": cert, "WHISTLE_TLS_KEY_FILE": key,
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, value)
			if _, err := Load(); err == nil {
				t.Fatal("invalid setting was accepted")
			}
		})
	}
	t.Setenv("WHISTLE_LISTEN_ADDR", ":8080")
	t.Setenv("WHISTLE_TLS_CERT_FILE", cert)
	t.Setenv("WHISTLE_TLS_KEY_FILE", key)
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
}

func TestSeeds(t *testing.T) {
	for _, raw := range []string{
		"", "1=https://a,2=https://b", "1=https://a,2=https://b,2=https://c",
		"1=https://a,2=https://A:443,3=https://c", "1=http://a,2=https://b,3=https://c",
		"0=https://a,2=https://b,3=https://c", "1=https://a:65536,2=https://b,3=https://c",
		"1=https://name@a,2=https://b,3=https://c", "1=https://a?q=x,2=https://b,3=https://c",
	} {
		if _, err := seedStores(raw); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
}
