package direct

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/connectapi"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// The fixture permits manifest initialization but leaves every publication
// uncertain. Every worker parks in its first storage operation until canceled.
type blockingStore struct {
	storage.Store
	publishes, waits atomic.Int32
}

func (s *blockingStore) Get(context.Context, string) (storage.Record, error) {
	return storage.Record{}, nil
}
func (s *blockingStore) Apply(_ context.Context, c storage.Change) error {
	if c.Publish != nil {
		s.publishes.Add(1)
		return storage.ErrUnknown
	}
	return nil
}
func (s *blockingStore) Inspect(context.Context, storage.Scope) (storage.Progress, error) {
	return storage.Progress{Partitions: 1, Principals: []string{"coordinator"}, Incarnation: []byte("cluster")}, nil
}
func (s *blockingStore) Scan(ctx context.Context, prefix string, _ string, _ int) ([]storage.Record, error) {
	if prefix == "" {
		return nil, nil
	}
	s.waits.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (s *blockingStore) Receive(ctx context.Context, _ storage.Scope, _ string) (storage.Frame, error) {
	s.waits.Add(1)
	<-ctx.Done()
	return storage.Frame{}, ctx.Err()
}

func newTestRuntime(t *testing.T) (*Runtime, *blockingStore) {
	t.Helper()
	store := new(blockingStore)
	b, err := broker.New(t.Context(), store, "flint", []broker.Topic{
		{Name: "jobs", PublishClientURI: "spiffe://test/publisher", Subscriptions: []broker.Subscription{{
			Name: "mail", PullClientURI: "spiffe://test/receiver", RedriveTopic: "retry", Principal: "coordinator", Partitions: 1,
			Operators: []broker.Operator{{Name: "admin", ClientURI: "spiffe://test/operator"}},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	brokers := map[string]*broker.Broker{"flint": b}
	r := &Runtime{brokers: brokers, service: connectapi.New(brokers, nil)}
	t.Cleanup(func() { r.Close() })
	return r, store
}

func remotePublisher(t *testing.T, h http.Handler) *sdk.Client {
	t.Helper()
	cert, key := testKeyPairPaths(t, "spiffe://test/publisher")
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = &tls.Config{ClientAuth: tls.VerifyClientCertIfGiven, ClientCAs: roots, MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	transport := srv.Client().Transport.(*http.Transport).Clone()
	transport.TLSClientConfig.Certificates = []tls.Certificate{pair}
	t.Cleanup(transport.CloseIdleConnections)
	client, err := sdk.NewClient(&http.Client{Transport: transport}, srv.URL, "flint")
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestNoFallbackAfterUnknown(t *testing.T) {
	r, store := newTestRuntime(t)
	ctx := t.Context()
	client, err := r.NewClient("spiffe://test/publisher", "flint")
	if err != nil {
		t.Fatal(err)
	}
	msg := &sdk.Message{Topic: "jobs", Id: "one", Data: []byte("body")}
	_, err = client.Publish(ctx, msg)
	if connect.CodeOf(err) != connect.CodeUnknown || store.publishes.Load() != 1 {
		t.Fatalf("Direct lost outcome: %d submissions, %v", store.publishes.Load(), err)
	}
	mux := http.NewServeMux()
	mux.Handle(r.Handler())
	for _, path := range []string{"/metrics", "/readyz", "/livez"} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("Handler claimed host path %s", path)
		}
	}
	remote := remotePublisher(t, mux)
	_, err = remote.Publish(ctx, msg)
	if connect.CodeOf(err) != connect.CodeUnknown || store.publishes.Load() != 2 {
		t.Fatalf("Remote lost outcome: %d submissions, %v", store.publishes.Load(), err)
	}
	for _, c := range []*sdk.Client{client, remote} {
		_, err = c.Publish(ctx, &sdk.Message{Topic: "jobs", Id: "two", Data: make([]byte, 512<<10)})
		if connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Fatalf("oversized message: %v", err)
		}
		_, err = c.Publish(ctx, &sdk.Message{Topic: "jobs", Id: "two", Data: []byte("body"), Type: string([]byte{0xff})})
		if connect.CodeOf(err) != connect.CodeInternal {
			t.Fatalf("malformed wire: %v", err)
		}
	}
	if store.publishes.Load() != 2 {
		t.Error("rejected publication reached storage")
	}
}

func TestWorkerLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, store := newTestRuntime(t)
		if _, err := r.NewClient("relative", "flint"); err == nil {
			t.Fatal("bound malformed URI")
		}
		c, err := r.NewClient("spiffe://test/receiver", "flint")
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if store.waits.Load() != 0 {
			t.Fatal("workers started implicitly")
		}
		done := make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		go func() { done <- r.RunWorkers(ctx) }()
		synctest.Wait()
		if store.waits.Load() != 3 {
			t.Fatalf("expected sweep and two lanes, got %d", store.waits.Load())
		}
		if r.RunWorkers(ctx) == nil {
			t.Fatal("started duplicate workers")
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !errors.Is(r.RunWorkers(ctx), context.Canceled) {
			t.Fatal("ignored canceled context")
		}
		go func() { done <- r.RunWorkers(t.Context()) }()
		poll := make(chan error, 1)
		go func() { _, err := c.Pull(t.Context(), "mail", sdk.LaneNormal, 0, "reader"); poll <- err }()
		synctest.Wait()
		if store.waits.Load() != 6 {
			t.Fatal("worker restart failed")
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := <-poll; connect.CodeOf(err) != connect.CodeCanceled {
			t.Fatalf("pending Pull returned %v", err)
		}
		if r.RunWorkers(t.Context()) == nil {
			t.Fatal("workers restarted after Close")
		}
	})
}

func TestTypedNilLookup(t *testing.T) {
	r, _ := newTestRuntime(t)
	direct, err := r.NewClient("spiffe://test/publisher", "flint")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(r.Handler())
	remote := remotePublisher(t, mux)
	for _, req := range []*sdk.GetEventRequest{
		{Lookup: (*pb.GetEventRequest_PublicationId)(nil)},
		{Lookup: (*pb.GetEventRequest_OriginalEventId)(nil)},
	} {
		for _, c := range []*sdk.Client{remote, direct} {
			if _, err := c.GetEvent(t.Context(), req); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatalf("typed nil lookup: %v", err)
			}
		}
	}
}
