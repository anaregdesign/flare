package identity

import (
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"os"
	"strings"
	"testing"
)

// The input models net/http's view after the TLS handshake. PeerCertificates
// alone supplies no identity, even if the leaf matches a configured caller.
func TestAuthenticationVectors(t *testing.T) {
	uri := func(raw string) *url.URL {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	app, other, bad := uri("spiffe://example.org/app"), uri("spiffe://example.org/other"), uri("spiffe://example.org/*")
	names := map[string][]*url.URL{
		"missing": nil, "one": {app}, "other": {other}, "invalid": {bad},
		"duplicate": {app, app}, "multiple": {app, other}, "mixed": {bad, app},
	}
	data, err := os.ReadFile("testdata/authentication.tsv")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		row := strings.Split(line, "\t")
		if len(row) != 3 {
			t.Fatal(line)
		}
		key := row[0] + "/" + row[1]
		sans, ok := names[row[1]]
		if !ok || seen[key] {
			t.Fatalf("invalid or duplicate case %s", key)
		}
		seen[key] = true
		peer := []*x509.Certificate{{URIs: sans}}
		var state *tls.ConnectionState
		switch row[0] {
		case "absent":
		case "unverified":
			state = &tls.ConnectionState{PeerCertificates: peer}
		case "verified":
			state = &tls.ConnectionState{PeerCertificates: peer, VerifiedChains: [][]*x509.Certificate{peer}}
		default:
			t.Fatal(line)
		}
		want := row[2]
		if want == "-" {
			want = ""
		}
		if got := ClientIdentity(state); got != want {
			t.Errorf("%s: got %q, want %q", key, got, want)
		}
	}
	if len(seen) != 21 {
		t.Fatalf("expected 21 cases, got %d", len(seen))
	}
	for _, bad := range []*url.URL{nil, uri("relative"), uri("urn:caller"), uri("spiffe://user@example.org/app"), uri("spiffe://example.org/app?x"), uri("spiffe://example.org/app#other"), uri("spiffe://:443/app"), uri("spiffe://example.org/%2A")} {
		state := &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{bad}}}}}
		if ClientIdentity(state) != "" {
			t.Errorf("invalid URI accepted %v", bad)
		}
	}
}
