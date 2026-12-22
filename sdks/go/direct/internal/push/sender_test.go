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
	}{
		{endpoint, "", ""},
		{endpoint, "target", "secret"},
		{endpoint, "", "secret\r\nFake: header"},
		{endpoint, " ", ""},
		{"https://secret@service.example", "", "secret"},
		{endpoint + "#secret", "", "secret"},
		{"https://:443", "", "secret"},
		{"https://example.org:0", "", "secret"},
		{"https://example.org:65536", "", "secret"},
		{"file:///secret", "", "secret"},
		{"http://127.0.0.1", "target", ""},
		{"http://127.0.0.1.example", "", "secret"},
		{"http://localhost", "", ""},
		{"http://169.254.169.254/", "", "secret"},
	} {
		if _, err := New(tc.url, tc.audience, tc.bearer); err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("expected safe error for %+v, got %v", tc, err)
		}
	}
	if _, err := New(endpoint, "", "a._~-+b/=="); err != nil {
		t.Fatal(err)
	}
	if _, err := New("http://[::1]:1234/jobs", "", ""); err != nil {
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
					r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("Content-Type") != "application/json" || r.Header.Values("Whistle-Progress") != nil {
					t.Errorf("unexpected delivery %v %v %q %v", r.Method, r.Header, got, err)
				}
				w.Header().Set("Location", "/other")
				w.WriteHeader(status)
				_, _ = io.WriteString(w, "secret response")
			}))
			defer server.Close()
			s, err := New(server.URL+"/jobs", "", "secret")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			got, _, err := s.Send(ctx, []byte(body), nil)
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
	s, err := New(target.URL+"/jobs", audience, "")
	if err != nil {
		t.Fatal(err)
	}
	s.client.Transport = target.Client().Transport
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, _, err := s.Send(ctx, []byte("{}"), nil); err == nil || strings.Contains(err.Error(), "secret") || delivered.Load() != 0 {
		t.Fatalf("failed token lookup must stop delivery, got %v", err)
	}
	if _, _, err := s.Send(ctx, []byte("{}"), nil); err != nil || delivered.Load() != 1 {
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
	s, err := New(server.URL, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Send(t.Context(), []byte("{}"), nil); err == nil {
		t.Fatal("accepted unbounded dispatch")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	cancel()
	if _, _, err := s.Send(ctx, []byte("{}"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled delivery = %v", err)
	}
	ctx, cancel = context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, _, err := s.Send(ctx, []byte("{}"), nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("slow delivery = %v", err)
	}
}

func TestContinueRequiresOfferAndHeader(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Whistle-Progress") == "" {
			w.Header().Set("Whistle-Continue", "1")
			w.WriteHeader(409)
			return
		}
		// Neither a trailer nor the body authorizes partial success.
		w.Header().Set("Trailer", "Whistle-Continue")
		w.WriteHeader(409)
		_, _ = io.WriteString(w, "1")
		w.Header().Set("Whistle-Continue", "1")
	}))
	defer server.Close()
	s, err := New(server.URL, "", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for _, offer := range []*uint64{nil, new(uint64)} {
		status, marker, err := s.Send(ctx, []byte("{}"), offer)
		if status != 409 || marker != 0 || err == nil {
			t.Fatal(status, marker, err)
		}
	}
}
