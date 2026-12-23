package direct

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/camp/workerpool"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/connectapi"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/metrics"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// The fixture permits manifest initialization but leaves every publication
// uncertain. Every worker parks in its first storage operation until canceled.
type blockingStore struct {
	storage.Store
	publishes, waits    atomic.Int32
	owners              sync.Map
	receiving, releases atomic.Int32
	blockRelease        bool
}

type samplingStore struct {
	*blockingStore
	gets, inspections, deadScans atomic.Int32
}

func (s *samplingStore) Get(context.Context, string) (storage.Record, error) {
	s.gets.Add(1)
	return storage.Record{}, nil
}
func (s *samplingStore) Inspect(context.Context, storage.Scope) (storage.Progress, error) {
	s.inspections.Add(1)
	return storage.Progress{Partitions: 2, Principals: []string{"coordinator"}, Incarnation: []byte("cluster")}, nil
}
func (s *samplingStore) Scan(_ context.Context, prefix, _ string, _ int) ([]storage.Record, error) {
	if strings.HasPrefix(prefix, "dead/") {
		s.deadScans.Add(1)
	}
	return nil, nil
}

func TestSamplerRequiresMountedMetrics(t *testing.T) {
	for _, mount := range []bool{false, true} {
		t.Run(fmt.Sprint(mount), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &samplingStore{blockingStore: new(blockingStore)}
				b, err := broker.New(t.Context(), store, "flint", []broker.Topic{{
					Name: "jobs", PublishClientURI: "publisher", Subscriptions: []broker.Subscription{{
						Name: "mail", PullClientURI: "receiver", RedriveTopic: "retry", Principal: "coordinator", Partitions: 2,
						Operators: []broker.Operator{{Name: "admin", ClientURI: "operator"}},
					}},
				}})
				if err != nil {
					t.Fatal(err)
				}
				m := metrics.New([]string{"spiffe://test/metrics"})
				b.EnableMetrics(m.Registry)
				brokers := map[string]*broker.Broker{"flint": b}
				r := &Runtime{brokers: brokers, receive: store.open, metrics: m, service: connectapi.New(brokers, m)}
				defer r.Close()
				store.gets.Store(0)
				store.inspections.Store(0)
				if mount && r.Metrics() == nil {
					t.Fatal("configured metrics unavailable")
				}
				limits := workerpool.DefaultLimits()
				pool, err := workerpool.New(limits)
				if err != nil {
					t.Fatal(err)
				}
				if err := r.RegisterWorkers(pool, limits.Workers); err != nil {
					t.Fatal(err)
				}
				if store.gets.Load() != 0 || store.inspections.Load() != 0 {
					t.Fatal("autonomous reads before pool start")
				}
				done := make(chan error, 1)
				go func() { done <- pool.Run(t.Context()) }()
				synctest.Wait()
				time.Sleep(30001 * time.Millisecond)
				synctest.Wait()
				if mount {
					if store.gets.Load() != 18 || store.inspections.Load() != 13 || store.deadScans.Load() != 3 {
						t.Fatalf("all-role sampling: Gets=%d Inspects=%d dead Scans=%d", store.gets.Load(), store.inspections.Load(), store.deadScans.Load())
					}
				} else if store.gets.Load() != 0 || store.inspections.Load() != 4 || store.deadScans.Load() != 0 {
					t.Fatalf("worker-only sampler reads: Gets=%d Inspects=%d dead Scans=%d", store.gets.Load(), store.inspections.Load(), store.deadScans.Load())
				}
				pool.Quiesce()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				gets, inspections, deadScans := store.gets.Load(), store.inspections.Load(), store.deadScans.Load()
				time.Sleep(time.Minute)
				if store.gets.Load() != gets || store.inspections.Load() != inspections || store.deadScans.Load() != deadScans {
					t.Fatal("autonomous reads after join")
				}
			})
		})
	}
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
func (s *blockingStore) Inspect(_ context.Context, scope storage.Scope) (storage.Progress, error) {
	v, _ := s.owners.Load(scope)
	owner, _ := v.(string)
	return storage.Progress{Owner: owner, Epoch: 7, Partitions: 1, Principals: []string{"coordinator"}, Incarnation: []byte("cluster")}, nil
}
func (s *blockingStore) Scan(ctx context.Context, prefix string, _ string, _ int) ([]storage.Record, error) {
	if prefix == "" || prefix == "lane/" {
		return nil, nil
	}
	s.waits.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (s *blockingStore) Release(ctx context.Context, scope storage.Scope, owner string, epoch uint64) error {
	if v, ok := s.owners.Load(scope); !ok || owner != v || epoch != 7 || s.receiving.Load() != 0 {
		return errors.New("premature or stale release")
	}
	s.releases.Add(1)
	if s.blockRelease {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}
func (s *blockingStore) open(ctx context.Context, members []storage.Member) (storage.Receiver, error) {
	for _, m := range members {
		s.owners.Store(m.Scope, m.Owner)
	}
	s.waits.Add(int32(len(members)))
	s.receiving.Add(1)
	return &blockedReceiver{ctx: ctx, s: s}, nil
}

type blockedReceiver struct {
	ctx context.Context
	s   *blockingStore
}

func (b *blockedReceiver) Receive() (*storage.Delivery, error) {
	<-b.ctx.Done()
	return nil, b.ctx.Err()
}
func (b *blockedReceiver) Refresh(int, uint64) error { return errors.New("unexpected refresh") }
func (b *blockedReceiver) Close() error              { b.s.receiving.Add(-1); return nil }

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
	r := &Runtime{brokers: brokers, receive: store.open, service: connectapi.New(brokers, nil)}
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

func TestHandoffLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, s := newTestRuntime(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- r.RunWorkers(ctx) }()
		synctest.Wait()
		if r.ReleaseAssignments(ctx) == nil {
			t.Fatal("released standalone pool from outside")
		}
		cancel()
		if err := <-done; err != nil || s.releases.Load() != 2 {
			t.Fatalf("standalone release %d: %v", s.releases.Load(), err)
		}

		pool, err := workerpool.New(workerpool.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		if err = r.RegisterWorkers(pool, workerpool.DefaultLimits().Workers); err != nil {
			t.Fatal(err)
		}
		go func() { done <- pool.Run(t.Context()) }()
		synctest.Wait()
		pool.Quiesce()
		if r.ReleaseAssignments(t.Context()) == nil || s.releases.Load() != 2 {
			t.Fatal("released before join")
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := r.ReleaseAssignments(t.Context()); err != nil || s.releases.Load() != 4 {
			t.Fatalf("borrowed release %d: %v", s.releases.Load(), err)
		}
		if r.ReleaseAssignments(t.Context()) == nil || s.releases.Load() != 4 {
			t.Fatal("repeated release")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		r, s := newTestRuntime(t)
		s.blockRelease = true
		pool, err := workerpool.New(workerpool.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		if err = r.RegisterWorkers(pool, workerpool.DefaultLimits().Workers); err != nil {
			t.Fatal(err)
		}
		go func() { _ = pool.Run(t.Context()) }()
		synctest.Wait()
		pool.Quiesce()
		<-pool.Done()
		expired, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		started := time.Now()
		if err := r.ReleaseAssignments(expired); !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != time.Second {
			t.Fatalf("shutdown budget ignored: %v", err)
		}
		if err := r.Close(); err != nil || s.releases.Load() != 1 {
			t.Fatalf("timeout cleanup replayed: %v", err)
		}
	})
}

func TestDedicatedTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, s := newTestRuntime(t)
		pool, err := workerpool.New(workerpool.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Register(workerpool.Task{ID: "blocked", Step: func(ctx context.Context) workerpool.Result {
			<-ctx.Done()
			return workerpool.Result{}
		}}); err != nil {
			t.Fatal(err)
		}
		if err := r.register(t.Context(), pool, workerpool.DefaultLimits().Workers); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- r.runDedicated(ctx, pool) }()
		synctest.Wait()
		start := time.Now()
		cancel()
		if err := <-done; err != nil || time.Since(start) != 7*time.Second || s.releases.Load() != 0 {
			t.Fatalf("drain timeout: %v after %v, releases=%d", err, time.Since(start), s.releases.Load())
		}
	})
}

func TestScaleDeadline(t *testing.T) {
	data, err := os.ReadFile("testdata/deadline.tsv")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var joined, remaining int64
		if _, err := fmt.Sscan(line, &joined, &remaining); err != nil {
			t.Fatal(err)
		}
		when := start.Add(time.Duration(joined) * time.Millisecond)
		if got := cleanupDeadline(start).Sub(when); got != time.Duration(remaining)*time.Millisecond {
			t.Fatal(line, got)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		r, s := newTestRuntime(t)
		s.blockRelease = true
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- r.RunWorkers(ctx) }()
		synctest.Wait()
		began := time.Now()
		cancel()
		if err := <-done; err != nil || time.Since(began) != 9*time.Second || s.releases.Load() != 1 {
			t.Fatal("unconfirmed release exceeded budget", err, time.Since(began), s.releases.Load())
		}
	})
}
