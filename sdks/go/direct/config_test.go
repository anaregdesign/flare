package direct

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
	policyPath      = "testdata/messaging.json"
	coordinatorName = "whistle-fixture"
)

func testCredentials() credentials {
	return credentials{readValue: os.ReadFile, seen: make(map[string]bool)}
}

func TestPrepare(t *testing.T) {
	cert, key := identity(t, "hitch://coordinator/"+coordinatorName)
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatal(err)
	}
	topics := settings(t)
	c := Config{Keyspace: "whistle", Hitch: sdk.DirectConfig{Credentials: sdk.Credentials{Certificate: pair}}, Policy: raw, Topics: encode(t, topics), ReadCredential: os.ReadFile}
	got, err := c.prepare()
	if err != nil {
		t.Fatal(err)
	}
	if got.metricsToken != "" || len(got.topics) != 1 || len(got.topics[0].Subscriptions) != 2 {
		t.Fatal("unexpected defaults or routes")
	}
	pull, push := got.topics[0].Subscriptions[0], got.topics[0].Subscriptions[1]
	if pull.Principal != coordinatorName || pull.Partitions != 1 || pull.PullToken == "" || pull.HistoryToken == "" ||
		pull.RedriveTopic != "retry-pull" || !pull.Operators[0].ReadPayload || !pull.Operators[0].Discard ||
		push.Push == nil || push.HistoryToken != "" || push.Operators[0].Discard || push.Operators[0].ReadPayload {
		t.Fatal("incorrect role or grant assignment")
	}

	for _, invalid := range []Config{
		{Keyspace: "wrong", Hitch: c.Hitch, Policy: raw, Topics: c.Topics, ReadCredential: os.ReadFile},
		{Keyspace: "whistle", Hitch: c.Hitch, Policy: raw, Topics: "[]", ReadCredential: os.ReadFile},
		{Keyspace: "whistle", Hitch: c.Hitch, Policy: raw, Topics: c.Topics},
	} {
		if _, err := invalid.prepare(); err == nil {
			t.Fatal("accepted invalid route configuration")
		}
	}
	for _, path := range []string{t.TempDir() + "/missing", write(t, []byte("short")), topics[0].PublishTokenFile, topics[0].Subscriptions[1].Push.TokenFile} {
		c.MetricsTokenFile = path
		if _, err := c.prepare(); err == nil {
			t.Fatal("accepted missing, malformed or reused scrape credential")
		}
	}
	c.MetricsTokenFile = tokenFile(t)
	if got, err := c.prepare(); err != nil || got.metricsToken == "" {
		t.Fatalf("loading scrape credential failed: %v", err)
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
		if _, err := testCredentials().read(write(t, []byte(token))); err == nil {
			t.Error("invalid credential accepted")
		}
	}
}
