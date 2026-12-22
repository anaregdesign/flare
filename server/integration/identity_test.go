package integration

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
)

func applicationClient(t *testing.T, role string) *http.Client {
	t.Helper()
	pem, err := os.ReadFile("/test-tls/server/ca.pem")
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("invalid application CA")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}
	if role != "" {
		dir := "/test-tls/" + role
		leaf, err := tls.LoadX509KeyPair(dir+"/cert.pem", dir+"/key.pem")
		if err != nil {
			t.Fatal(err)
		}
		// Offer the selected test certificate even when the Server requests
		// a different issuer. This exercises rejection during the handshake.
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return &leaf, nil
		}
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}, Timeout: 25 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

// Exercise both the Server and the embedded handler over authenticated TLS.
// A caller cannot claim the publisher or metrics identity through headers.
func (f *fixture) checkClientIdentities() {
	t := f.t
	t.Helper()
	base := address
	if !f.embedded {
		for _, path := range []string{"/livez", "/readyz"} {
			resp, err := f.scraper.Get(base + path)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("exposed %s on RPC port", path)
			}
		}
	}
	if f.embedded {
		base = f.direct.server.URL
	}
	claim := func(header http.Header, role string) {
		header.Set("Authorization", "Bearer "+role)
		header.Set("X-Client-URI", "spiffe://whistle.test/"+role)
		header.Set("X-Forwarded-Client-Cert", "URI=spiffe://whistle.test/"+role)
	}
	for _, tc := range []struct {
		role   string
		code   connect.Code
		status int
	}{
		{"", connect.CodeUnauthenticated, http.StatusUnauthorized},
		{"no-uri", connect.CodeUnauthenticated, http.StatusUnauthorized},
		{"invalid-uri", connect.CodeUnauthenticated, http.StatusUnauthorized},
		{"ambiguous", connect.CodeUnauthenticated, http.StatusUnauthorized},
		{"pull", connect.CodePermissionDenied, http.StatusForbidden},
		// A scrape grant does not authorize RPCs, and vice versa. The
		// publisher alone can learn whether this unused key exists.
		{"metrics", connect.CodePermissionDenied, http.StatusOK},
		{"publisher", connect.CodeNotFound, http.StatusForbidden},
	} {
		hc := applicationClient(t, tc.role)
		if tc.role == "" && !f.embedded {
			for _, path := range []string{"/metrics", pbconnect.WhistleServiceLookupPublishProcedure, "/readyz"} {
				if resp, err := hc.Get(base + path); err == nil {
					resp.Body.Close()
					t.Fatalf("anonymous client reached mTLS listener: %s", path)
				}
			}
			continue
		}
		c := pbconnect.NewWhistleServiceClient(hc, base)
		req := connect.NewRequest(&pb.LookupPublishRequest{Namespace: "flint", Topic: "jobs", Id: "unauthorized"})
		claim(req.Header(), "publisher")
		_, err := c.LookupPublish(t.Context(), req)
		expectCode(t, err, tc.code)
		scrape, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		claim(scrape.Header, "metrics")
		resp, err := hc.Do(scrape)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Fatalf("metrics status for %q was %d, want %d", tc.role, resp.StatusCode, tc.status)
		}
	}
	if resp, err := applicationClient(t, "untrusted").Get(base + "/metrics"); err == nil {
		resp.Body.Close()
		t.Fatalf("untrusted client reached HTTP with status %d", resp.StatusCode)
	}
}
