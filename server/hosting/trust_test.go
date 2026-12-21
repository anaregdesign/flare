package hosting

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// Two issuers sign exactly the same authorized URI. Subject names also
// coincide. Matching issuer or SAN strings alone cannot distinguish them.
func issuer(t *testing.T) (*x509.Certificate, tls.Certificate) {
	t.Helper()
	key := func() *ecdsa.PrivateKey {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	caKey, leafKey := key(), key()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "issuer"}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	name, err := url.Parse("spiffe://example.org/app")
	if err != nil {
		t.Fatal(err)
	}
	client := &x509.Certificate{
		SerialNumber: big.NewInt(2), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, URIs: []*url.URL{name},
	}
	der, err = x509.CreateCertificate(rand.Reader, client, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return ca, tls.Certificate{Certificate: [][]byte{der}, PrivateKey: leafKey, Leaf: leaf}
}

func TestHostingTrust(t *testing.T) {
	ca, cert := issuer(t)
	other, foreign := issuer(t)
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	check := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			w.WriteHeader(401)
			return
		}
		w.WriteHeader(204)
	})
	rt := newRuntime(&testService{handler: check, metrics: check}, roots)
	defer rt.Close()
	n := 0
	for _, line := range strings.Split(strings.TrimSpace(vectors), "\n") {
		v := strings.Fields(line)
		if v[0] != "trust" {
			continue
		}
		n++
		root, leaf := ca, cert.Leaf
		if v[3] == "false" {
			root, leaf = other, foreign.Leaf
		}
		state := &tls.ConnectionState{Version: tls.VersionTLS12, PeerCertificates: []*x509.Certificate{leaf}}
		if v[1] == "true" {
			state.Version = tls.VersionTLS13
		}
		if v[2] == "true" {
			state.VerifiedChains = [][]*x509.Certificate{{leaf, root}}
		}
		if rt.trusted(state) != (v[4] == "true") {
			t.Fatal(line)
		}
	}
	if n != 8 || rt.trusted(nil) {
		t.Fatal("missing trust vectors")
	}
	mux := http.NewServeMux()
	mux.Handle(rt.Handler())
	mux.Handle("GET /whistle/metrics", rt.Metrics())
	srv := httptest.NewUnstartedServer(mux)
	union := roots.Clone()
	union.AddCert(other)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: union}
	srv.StartTLS()
	defer srv.Close()
	for _, tc := range []struct {
		pair tls.Certificate
		want int
	}{{cert, 204}, {foreign, 401}} {
		transport := srv.Client().Transport.(*http.Transport).Clone()
		transport.TLSClientConfig.Certificates = []tls.Certificate{tc.pair}
		client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
		for _, path := range []string{"/whistle.v1.WhistleService/Publish", "/whistle/metrics"} {
			res, err := client.Get(srv.URL + path)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			if res.StatusCode != tc.want {
				t.Fatalf("%s: %d", path, res.StatusCode)
			}
		}
		transport.CloseIdleConnections()
	}
}
