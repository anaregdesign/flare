package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/camp/workerpool"
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/server/hosting"
	"google.golang.org/protobuf/proto"
)

// Reuse the full delivery and restart suite. Only the host and client
// construction differ. The fixture owns the HTTP listener for parity calls.
type embeddedHost struct {
	cfg     hosting.Config
	runtime *hosting.Runtime
	worker  *hosting.Runtime
	server  *httptest.Server
	done    chan error
	pool    *workerpool.Pool
}

func (f *fixture) startEmbedded() {
	t := f.t
	t.Helper()
	values := make(map[string]string, len(f.env))
	for _, env := range f.env {
		name, value, _ := strings.Cut(env, "=")
		values[name] = value
	}
	for _, key := range []string{"WHISTLE_LISTEN_ADDR", "WHISTLE_TLS_CERT_FILE", "WHISTLE_TLS_KEY_FILE"} {
		delete(values, key)
	}
	cfg, err := hosting.Load(func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if names := cfg.Keyspaces(); len(names) != 2 || names[0] != "whistle.flint" || names[1] != "whistle.preview" {
		t.Fatalf("invalid reservations %v", names)
	}
	// Start two replicas concurrently on both fresh Keyspaces. If Store
	// election is still in progress, close every successful sibling and retry.
	var opened [2]*hosting.Runtime
	for {
		var group sync.WaitGroup
		var results [2]error
		for i := range opened {
			group.Go(func() { opened[i], results[i] = hosting.Open(ctx, cfg) })
		}
		group.Wait()
		if results[0] == nil && results[1] == nil {
			break
		}
		for _, s := range opened {
			if s != nil {
				_ = s.Close()
			}
		}
		if ctx.Err() != nil {
			t.Fatalf("opening replicas after Hitch startup: %v", results)
		}
		time.Sleep(250 * time.Millisecond)
	}
	rt := opened[0]
	if err := opened[1].Close(); err != nil {
		t.Fatal(err)
	}
	// A sibling can fail after the broker initializes its manifest, before
	// any handler or worker starts. Cleanup and reopen must be safe.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	rt, err = hosting.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	mux := http.NewServeMux()
	mux.Handle(rt.Handler())
	mux.Handle("GET /metrics", rt.Metrics())
	server := httptest.NewUnstartedServer(mux)
	pair, err := tls.LoadX509KeyPair("/test-tls/server/cert.pem", "/test-tls/server/key.pem")
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	for _, path := range []string{cfg.ClientCAFile(), "/test-tls/foreign-publisher/ca.pem"} {
		pem, err := os.ReadFile(path)
		if err != nil || !roots.AppendCertsFromPEM(pem) {
			t.Fatalf("loading shared listener CA: %v", err)
		}
	}
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientCAs: roots, ClientAuth: tls.VerifyClientCertIfGiven, Certificates: []tls.Certificate{pair}}
	server.StartTLS()
	f.direct = &embeddedHost{cfg: cfg, runtime: rt, server: server}
	if !rt.StorageReady(ctx) || rt.Ready(ctx) {
		t.Fatal("opening a replica must establish storage readiness only")
	}
	worker := rt
	if f.split {
		t.Log("serving RPCs without workers, running delivery on a separate Hitch client")
		worker, err = hosting.Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = worker.Close() })
		f.direct.worker = worker
	}
	client := func(role string) *sdk.Client {
		if f.split && (role == "pull" || role == "publisher") {
			c, err := sdk.NewClient(applicationClient(t, role), server.URL, "flint")
			if err != nil {
				t.Fatal(err)
			}
			return c
		}
		c, err := rt.NewClient("spiffe://whistle.test/"+role, "flint")
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	f.publisher, f.reader, f.pull = client("publisher"), client("reader"), client("pull")
	f.restricted, f.operator = client("restricted"), client("operator")
	done := make(chan error, 1)
	f.direct.done = done
	limits := workerpool.DefaultLimits()
	limits.Workers, limits.Streams, limits.Queue = 1, 1, 1
	pool, err := workerpool.New(limits)
	if err != nil {
		t.Fatal(err)
	}
	if err = worker.RegisterWorkers(pool, limits.Workers); err != nil {
		t.Fatal(err)
	}
	if worker.Ready(ctx) {
		t.Fatal("ready before pool activation")
	}
	f.direct.pool = pool
	go func() { done <- pool.Run(t.Context()) }()
	for !worker.Ready(ctx) {
		if ctx.Err() != nil {
			t.Fatal("Whistle workers never became ready")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if f.split && (rt.Ready(ctx) || !rt.StorageReady(ctx)) {
		t.Fatal("worker and RPC-only readiness crossed replicas")
	}
}

func (f *fixture) stopEmbedded() {
	if f.direct == nil {
		return
	}
	t, h := f.t, f.direct
	f.direct = nil
	h.runtime.Drain()
	if h.runtime.StorageReady(t.Context()) {
		t.Fatal("draining RPC replica still ready")
	}
	h.server.Close()
	worker := h.runtime
	if h.worker != nil {
		if t.Context().Err() == nil && !h.worker.Ready(t.Context()) {
			t.Fatal("draining RPC replica stopped independent worker")
		}
		worker = h.worker
	}
	h.pool.Quiesce()
	worker.Drain()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case err := <-h.done:
		if err != nil {
			t.Error(err)
		}
		if err := worker.ReleaseAssignments(shutdown); err != nil {
			t.Errorf("Assignment handoff: %v", err)
		}
	case <-shutdown.Done():
		h.pool.Drain()
		t.Fatal("worker shutdown timed out")
	}
	if h.worker != nil {
		if err := h.worker.Close(); err != nil {
			t.Error(err)
		}
	}
	if err := h.runtime.Close(); err != nil {
		t.Error(err)
	}
	if _, err := h.runtime.NewClient("spiffe://whistle.test/publisher", "flint"); err == nil {
		t.Error("opened client on closed runtime")
	}
	if _, err := f.reader.LookupPublish(context.Background(), "jobs", "first"); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("closed client result: %v", err)
	}
	if err := h.runtime.Close(); err != nil {
		t.Error(err)
	}
}

// A second worker starts while the first still holds the source lease.
// It cannot create another acquisition Tick until the first worker exits.
// The same outstanding Pull spans both ownership changes.
func (f *fixture) transferToStandby(first uint64) uint64 {
	t := f.t
	t.Helper()
	wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	standby, err := hosting.Open(wait, f.direct.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer standby.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- standby.RunWorkers(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for !standby.Ready(wait) {
		if wait.Err() != nil {
			t.Fatal("standby never became ready")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case e := <-f.acquired:
		t.Fatalf("competing assignment %d before drain", e)
	case <-time.After(500 * time.Millisecond):
	}
	started := time.Now()
	f.stop()
	epoch := f.acquisition(first)
	t.Logf("standby received acquisition Tick, epochs %d to %d in %s", first, epoch, time.Since(started))
	return epoch
}

func (f *fixture) checkParity() {
	t, ctx := f.t, f.t.Context()
	remote, err := sdk.NewClient(applicationClient(t, "publisher"), f.direct.server.URL, "flint")
	if err != nil {
		t.Fatal(err)
	}
	// Scheduled publications keep the delivery offsets of the shared tests
	// unchanged. The model checks acceptance and the durable producer slot.
	due := time.Now().Add(time.Hour).UnixMilli()
	receipts := map[string]*sdk.PublishResponse{}
	checkRouteParity(t, func(id, route, op string) error {
		c := f.publisher
		if route == "remote" {
			c = remote
		}
		key := "parity-" + id
		switch op {
		case "read":
			got, err := c.LookupPublish(ctx, "jobs", key)
			if err == nil && !proto.Equal(got, receipts[key]) {
				t.Fatalf("lookup changed saved receipt: %v", got)
			}
			return err
		case "invalid":
			_, err := c.Publish(ctx, &sdk.Message{Topic: "jobs", Id: key, NotBefore: due})
			return err
		default:
			res, err := c.Publish(ctx, &sdk.Message{Topic: "jobs", Id: key, NotBefore: due, Data: []byte("parity")})
			if err == nil {
				if res.Duplicate {
					t.Fatal("unexpected duplicate")
				}
				res.Duplicate = true
				receipts[key] = res
			}
			return err
		}
	})
	denied := &sdk.Message{Topic: "jobs", Id: "denied", Data: []byte("denied")}
	_, err = f.reader.Publish(ctx, denied)
	expectCode(t, err, connect.CodePermissionDenied)
	_, err = remote.LookupPublish(ctx, "jobs", "denied")
	expectCode(t, err, connect.CodeNotFound)
	for _, r := range receipts {
		if _, err := f.publisher.CancelScheduled(ctx, r.PublicationId); err != nil {
			t.Fatal(err)
		}
	}
}
