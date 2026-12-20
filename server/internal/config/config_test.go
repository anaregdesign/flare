package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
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

func tokenFile(t *testing.T) string {
	return write(t, []byte(rand.Text()+rand.Text()+"\n"))
}

func settings(t *testing.T) []topic {
	t.Helper()
	return []topic{{
		Name: "jobs", PublishTokenFile: tokenFile(t),
		Subscriptions: []subscription{
			{Name: "pull", RedriveTopic: "retry-pull", PullTokenFile: tokenFile(t),
				HistoryTokenFile: tokenFile(t),
				Operators:        []operator{{Name: "admin", TokenFile: tokenFile(t), ReadPayload: true, Discard: true}}},
			{Name: "push", RedriveTopic: "retry-push",
				Push:      &destination{Endpoint: "https://example.com/work", TokenFile: tokenFile(t)},
				Operators: []operator{{Name: "limited", TokenFile: tokenFile(t)}}},
		},
	}}
}

func encode(t *testing.T, value any) string {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

const (
	policyPath      = "../../../deploy/compose/messaging.json"
	coordinatorName = "whistle-fixture"
)

func TestLoad(t *testing.T) {
	cert, key := identity(t, "hitch://coordinator/"+coordinatorName)
	topics := settings(t)
	env := map[string]string{
		"WHISTLE_METRICS_TOKEN_FILE": "",
		"WHISTLE_HITCH_SEEDS":        "1=https://one:8443,2=https://two:8443,3=https://three:8443",
		"WHISTLE_HITCH_CA_FILE":      cert, "WHISTLE_HITCH_CERT_FILE": cert, "WHISTLE_HITCH_KEY_FILE": key,
		"WHISTLE_HITCH_POLICY_FILE": policyPath, "WHISTLE_TOPICS": encode(t, topics),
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
	if c.MetricsToken != "" || c.Address != "127.0.0.1:8080" || c.Keyspace != "whistle" || len(c.Topics) != 1 || len(c.Topics[0].Subscriptions) != 2 {
		t.Fatal("unexpected defaults or routes")
	}
	pull, push := c.Topics[0].Subscriptions[0], c.Topics[0].Subscriptions[1]
	if pull.Principal != coordinatorName || pull.Partitions != 1 || pull.PullToken == "" || pull.HistoryToken == "" ||
		pull.RedriveTopic != "retry-pull" || !pull.Operators[0].ReadPayload || !pull.Operators[0].Discard ||
		push.Push == nil || push.HistoryToken != "" || push.Operators[0].Discard || push.Operators[0].ReadPayload {
		t.Fatal("incorrect role or grant assignment")
	}
	for name, value := range map[string]string{
		"WHISTLE_HITCH_SEEDS": "", "WHISTLE_HITCH_CA_FILE": key, "WHISTLE_HITCH_KEY_FILE": cert,
		"WHISTLE_HITCH_POLICY_FILE": "", "WHISTLE_HITCH_KEYSPACE": "wrong", "WHISTLE_TOPICS": "[]",
		"WHISTLE_LISTEN_ADDR": "0.0.0.0:8080", "WHISTLE_TLS_CERT_FILE": cert, "WHISTLE_TLS_KEY_FILE": key,
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, value)
			if _, err := Load(); err == nil {
				t.Fatal("invalid setting was accepted")
			}
		})
	}
	t.Run("scrape credentials", func(t *testing.T) {
		for _, path := range []string{t.TempDir() + "/missing", write(t, []byte("short")), topics[0].PublishTokenFile, topics[0].Subscriptions[1].Push.TokenFile} {
			t.Setenv("WHISTLE_METRICS_TOKEN_FILE", path)
			if _, err := Load(); err == nil {
				t.Fatal("accepted missing, malformed or reused scrape credential")
			}
		}
		t.Setenv("WHISTLE_METRICS_TOKEN_FILE", tokenFile(t))
		if got, err := Load(); err != nil || got.MetricsToken == "" {
			t.Fatalf("loading scrape credential failed: %v", err)
		}
	})
	t.Setenv("WHISTLE_LISTEN_ADDR", ":8080")
	t.Setenv("WHISTLE_TLS_CERT_FILE", cert)
	t.Setenv("WHISTLE_TLS_KEY_FILE", key)
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
}

func TestCoordinatorIdentity(t *testing.T) {
	for _, names := range [][]string{
		nil, {"hitch://client/peer"}, {"hitch://coordinator/alias/path"},
		{"hitch://coordinator/peer", "hitch://coordinator/other"},
		{"hitch://coordinator/%70eer"}, {"hitch://coordinator/peer?q=1"},
	} {
		cert, key := identity(t, names...)
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := coordinator(pair); err == nil {
			t.Errorf("accepted %v", names)
		}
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

func TestAmbiguousJSON(t *testing.T) {
	for _, raw := range []string{
		`[{"name":"a","name":"b"}]`, `[{"NAME":"a"}]`, `[{"name":"a","secret":"b"}]`, `[{}] []`,
		`[{"subscriptions":[{"operators":[{"discard":false,"discard":true}]}]}]`,
	} {
		if _, err := array[topic]([]byte(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestTokenFiles(t *testing.T) {
	for _, token := range []string{"", "short", strings.Repeat("A", 4097), strings.Repeat("a b", 20)} {
		if _, err := (credentials{}).read(write(t, []byte(token))); err == nil {
			t.Error("invalid credential accepted")
		}
	}
}
