package push

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfiguration(t *testing.T) {
	const endpoint = "https://service.example/jobs"
	for _, tc := range []struct {
		url, audience, bearer string
		timeout               time.Duration
	}{
		{endpoint, "", "secret", time.Second - 1},
		{endpoint, "", "secret", 20*time.Second + 1},
		{endpoint, "", "", time.Second},
		{endpoint, "target", "secret", time.Second},
		{endpoint, "", "secret\r\nFake: header", time.Second},
		{endpoint, " ", "", time.Second},
		{"https://secret@service.example", "", "secret", time.Second},
		{endpoint + "#secret", "", "secret", time.Second},
		{"https://:443", "", "secret", time.Second},
		{"https://example.org:0", "", "secret", time.Second},
		{"https://example.org:65536", "", "secret", time.Second},
		{"file:///secret", "", "secret", time.Second},
		{"http://127.0.0.1", "target", "", time.Second},
		{"http://127.0.0.1.example", "", "secret", time.Second},
		{"http://localhost", "", "", time.Second},
		{"http://169.254.169.254/", "", "secret", time.Second},
	} {
		if _, err := New(tc.url, tc.audience, tc.bearer, tc.timeout); err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("expected safe error for %+v, got %v", tc, err)
		}
	}
	if _, err := New(endpoint, "", "a._~-+b/==", 20*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := New("http://[::1]:1234/jobs", "", "", time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestSend(t *testing.T) {
	const body = `{"data":"YWJj"}`
	for _, status := range []int{200, 202, 204, 299, 300, 302, 307, 400, 429, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/jobs" {
					t.Errorf("followed redirect to %v", r.URL)
					return
				}
				got, err := io.ReadAll(r.Body)
				if err != nil || string(got) != body || r.Method != http.MethodPost ||
					r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("unexpected delivery %v %v %q %v", r.Method, r.Header, got, err)
				}
				w.Header().Set("Location", "/other")
				w.WriteHeader(status)
				_, _ = io.WriteString(w, "secret response")
			}))
			defer server.Close()
			s, err := New(server.URL+"/jobs", "", "secret", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			got, err := s.Send(t.Context(), []byte(body))
			if got != status {
				t.Fatalf("status=%d", got)
			}
			if (err == nil) != (status < 300) || (err != nil && strings.Contains(err.Error(), "secret")) {
				t.Fatalf("Send = %v", err)
			}
		})
	}
}

func TestGoogleIDToken(t *testing.T) {
	const audience = "https://worker.run.app"
	claims := fmt.Sprintf(`{"exp":%d,"aud":%q}`, time.Now().Add(time.Hour).Unix(), audience)
	token := "header." + base64.RawURLEncoding.EncodeToString([]byte(claims)) + ".signature"
	var requests atomic.Int32
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/computeMetadata/v1/instance/service-accounts/default/identity" ||
			r.URL.Query().Get("audience") != audience || r.Header.Get("Metadata-Flavor") != "Google" {
			t.Errorf("unexpected metadata request %v", r.URL)
		}
		if requests.Add(1) == 1 {
			http.Error(w, "secret metadata error", http.StatusForbidden)
			return
		}
		_, _ = io.WriteString(w, token)
	}))
	defer metadata.Close()
	t.Setenv("GCE_METADATA_HOST", metadata.Listener.Addr().String())
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	var delivered atomic.Int32
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("missing Google ID token")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()
	s, err := New(target.URL+"/jobs", audience, "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	s.client.Transport = target.Client().Transport
	if _, err := s.Send(t.Context(), []byte("{}")); err == nil || strings.Contains(err.Error(), "secret") || delivered.Load() != 0 {
		t.Fatalf("failed token lookup must stop delivery, got %v", err)
	}
	if _, err := s.Send(t.Context(), []byte("{}")); err != nil || delivered.Load() != 1 {
		t.Fatalf("authenticated delivery failed, got %v", err)
	}
}

func TestSendDeadlineAndCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			t.Error("push request did not time out")
		}
	}))
	defer server.Close()
	s, err := New(server.URL, "", "", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Send(ctx, []byte("{}")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled delivery = %v", err)
	}
	if _, err := s.Send(t.Context(), []byte("{}")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("slow delivery = %v", err)
	}
}
