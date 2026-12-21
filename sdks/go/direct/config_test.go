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

func testKeyPairPaths(t *testing.T, names ...string) (string, string) {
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
		Name: "jobs", PublishClientURI: "spiffe://test/publisher",
		Subscriptions: []subscription{
			{Name: "pull", RedriveTopic: "retry-pull", PullClientURI: "spiffe://test/receiver",
				HistoryClientURI: "spiffe://test/history",
				Operators:        []operator{{Name: "admin", ClientURI: "spiffe://test/admin", ReadPayload: true, Discard: true}}},
			{Name: "push", RedriveTopic: "retry-push",
				Push:      &destination{Endpoint: "https://example.com/work", TokenFile: tokenFile(t)},
				Operators: []operator{{Name: "limited", ClientURI: "spiffe://test/limited"}}},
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
	cert, key := testKeyPairPaths(t, "hitch://coordinator/"+coordinatorName)
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatal(err)
	}
	topics := settings(t)
	ns := func(name string, topics []topic) []Namespace {
		return []Namespace{{Name: name, Topics: json.RawMessage(encode(t, topics))}}
	}
	c := Config{Hitch: sdk.DirectConfig{Credentials: sdk.Credentials{Certificate: pair}}, Policy: raw, Namespaces: ns("flint", topics), ReadCredential: os.ReadFile}
	got, err := c.prepare()
	if err != nil {
		t.Fatal(err)
	}
	if len(got[0].topics) != 1 || len(got[0].topics[0].Subscriptions) != 2 {
		t.Fatal("unexpected defaults or routes")
	}
	pull, push := got[0].topics[0].Subscriptions[0], got[0].topics[0].Subscriptions[1]
	if pull.Principal != coordinatorName || pull.Partitions != 1 || pull.PullClientURI != "spiffe://test/receiver" || pull.HistoryClientURI != "spiffe://test/history" ||
		pull.RedriveTopic != "retry-pull" || !pull.Operators[0].ReadPayload || !pull.Operators[0].Discard ||
		push.Push == nil || push.HistoryClientURI != "" || push.Operators[0].Discard || push.Operators[0].ReadPayload {
		t.Fatal("incorrect role or grant assignment")
	}

	for _, invalid := range []Config{
		{Namespaces: ns("wrong", topics), Hitch: c.Hitch, Policy: raw, ReadCredential: os.ReadFile},
		{Hitch: c.Hitch, Policy: raw, Namespaces: nil, ReadCredential: os.ReadFile},
		{Hitch: c.Hitch, Policy: raw, Namespaces: c.Namespaces},
	} {
		if _, err := invalid.prepare(); err == nil {
			t.Fatal("accepted invalid route configuration")
		}
	}
	for _, uris := range [][]string{{""}, {"relative"}, {"spiffe://test/metrics", "spiffe://test/metrics"}} {
		c.MetricsClientURIs = uris
		if _, err := c.prepare(); err == nil {
			t.Fatal("accepted invalid or duplicate metrics client URI")
		}
	}
	c.MetricsClientURIs = []string{"spiffe://test/metrics", "spiffe://test/reader"}
	c.ReadCredential = func(path string) ([]byte, error) {
		if path != topics[0].Subscriptions[1].Push.TokenFile {
			t.Fatal("resolved an inbound identity as a secret")
		}
		return os.ReadFile(path)
	}
	if _, err := c.prepare(); err != nil {
		t.Fatalf("loading metrics readers failed: %v", err)
	}
	topics[0].PublishClientURI = "publisher"
	c.Namespaces = ns("flint", topics)
	if _, err := c.prepare(); err == nil {
		t.Fatal("accepted malformed publisher URI")
	}
}

func TestCoordinatorIdentity(t *testing.T) {
	for _, names := range [][]string{
		nil, {"hitch://client/peer"}, {"hitch://coordinator/alias/path"},
		{"hitch://coordinator/peer", "hitch://coordinator/other"},
		{"hitch://coordinator/%70eer"}, {"hitch://coordinator/peer?q=1"},
	} {
		cert, key := testKeyPairPaths(t, names...)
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
		`[{"publish_token_file":"/publisher"}]`, `[{"subscriptions":[{"pull_token_file":"/worker"}]}]`,
		`[{"subscriptions":[{"history_token_file":"/reader"}]}]`,
		`[{"subscriptions":[{"operators":[{"token_file":"/operator"}]}]}]`,
		`[{"name":"a","name":"b"}]`, `[{"NAME":"a"}]`, `[{"name":"a","secret":"b"}]`, `[{}] []`,
		`[{"subscriptions":[{"operators":[{"discard":false,"discard":true}]}]}]`,
	} {
		if _, err := array[topic]([]byte(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestPushTokenFiles(t *testing.T) {
	for _, token := range []string{"", "short", strings.Repeat("A", 4097), strings.Repeat("a b", 20)} {
		if _, err := testCredentials().read(write(t, []byte(token))); err == nil {
			t.Error("invalid credential accepted")
		}
	}
}

// WH-NS-01..02. Preserve leading and trailing spaces in the Lean corpus.
func TestNamespaceVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/namespaces.tsv")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) != 17 {
		t.Fatal("incomplete Namespace corpus")
	}
	r, _ := newTestRuntime(t)
	r.brokers["preview"] = r.brokers["flint"]
	for _, line := range lines {
		f := strings.Split(line, "\t")
		if len(f) != 4 || f[0] != "name" {
			t.Fatal(line)
		}
		f = f[1:]
		ns, err := ParseNamespaces(`[{"name":` + encode(t, f[0]) + `,"topics":[{}]}]`)
		if (err == nil) != (f[1] == "true") {
			t.Fatalf("registration %q: %v", line, err)
		}
		if err == nil {
			cfg := Config{Namespaces: ns}
			if got := cfg.Keyspaces(); len(got) != 1 || got[0] != "whistle."+f[0] || len(got[0]) > 64 {
				t.Fatalf("bad mapping %q", got)
			}
			if validateNamespaces(append(ns, ns...)) == nil {
				t.Fatal("duplicate registration")
			}
		}
		_, err = r.NewClient("spiffe://test/worker", f[0])
		if (err == nil) != (f[2] == "true") {
			t.Fatalf("resolution %q: %v", line, err)
		}
	}
	for _, raw := range []string{`[]`, `null`, `[{"name":"a","topics":[]}]`, `[{"name":"a","keyspace":"other","topics":[{}]}]`, `[{"name":"a","name":"b","topics":[{}]}]`} {
		if _, err := ParseNamespaces(raw); err == nil {
			t.Fatal("accepted", raw)
		}
	}
}
