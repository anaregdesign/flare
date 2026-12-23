package hosting

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/anaregdesign/camp/workerpool"

	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/sdks/go/direct"
)

type service interface {
	Handler() (string, http.Handler)
	Metrics() http.Handler
	Ping(context.Context) error
	RunWorkers(context.Context) error
	WorkersReady() bool
	RegisterWorkers(*workerpool.Pool, int) error
	ReleaseAssignments(context.Context) error
	NewClient(string, string) (*sdk.Client, error)
	Close() error
}

// Runtime owns the Direct brokers and its Hitch client. Do not copy a Runtime.
type Runtime struct {
	service   service
	roots     *x509.CertPool
	drain     context.Context
	stop      context.CancelFunc
	mu        sync.Mutex
	run       *workerRun
	borrowed  *workerpool.Pool
	active    sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

type workerRun struct {
	ctx    context.Context
	cancel context.CancelFunc
}

var errDraining = errors.New("Whistle runtime draining")

// Open may initialize the routing manifest. Close every successful Open,
// including when a later startup step fails. ctx only bounds startup.
func Open(ctx context.Context, cfg Config) (*Runtime, error) {
	if cfg.product.ClientCAs == nil {
		return nil, errors.New("missing Whistle client CA")
	}
	s, err := direct.Open(ctx, cfg.product.Config)
	if err != nil {
		return nil, err
	}
	return newRuntime(s, cfg.product.ClientCAs), nil
}

func newRuntime(s service, roots *x509.CertPool) *Runtime {
	ctx, cancel := context.WithCancel(context.Background())
	return &Runtime{service: s, roots: roots, drain: ctx, stop: cancel}
}

// NewClient binds a trusted in-process caller to the same broker and pools.
// The host authenticates and stops its local callers before draining.
func (r *Runtime) NewClient(caller, namespace string) (*sdk.Client, error) {
	if r.drain.Err() != nil {
		return nil, errDraining
	}
	return r.service.NewClient(caller, namespace)
}

// Handler returns only the RPC prefix and Handler. The host must verify
// client certificates on its TLS 1.3+ listener and preserve request TLS state.
func (r *Runtime) Handler() (string, http.Handler) {
	path, h := r.service.Handler()
	return path, r.protect(h, true)
}

// Metrics returns the separately protected scrape handler, or nil if disabled.
// Call before worker registration only when mounting this endpoint. Worker-only
// hosts omit this call even when their configuration contains scrape grants.
func (r *Runtime) Metrics() http.Handler {
	h := r.service.Metrics()
	if h == nil {
		return nil
	}
	return r.protect(h, false)
}

// A shared listener may trust other issuers. Only accept the verified leaf
// when it also verifies as a client with the Whistle CA bundle.
func (r *Runtime) trusted(state *tls.ConnectionState) bool {
	if state == nil || state.Version < tls.VersionTLS13 || len(state.VerifiedChains) == 0 ||
		len(state.VerifiedChains[0]) == 0 || len(state.PeerCertificates) == 0 {
		return false
	}
	leaf := state.PeerCertificates[0]
	if !leaf.Equal(state.VerifiedChains[0][0]) {
		return false
	}
	intermediates := x509.NewCertPool()
	for _, cert := range state.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}
	_, err := leaf.Verify(x509.VerifyOptions{
		Roots: r.roots, Intermediates: intermediates,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	return err == nil
}

func (r *Runtime) protect(next http.Handler, rpc bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if rpc && r.drain.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !r.trusted(req.TLS) {
			// Keep Direct's Connect errors, grant checks and instrumentation.
			// Never mutate the listener's shared connection state.
			req = req.WithContext(req.Context())
			req.TLS = nil
		}
		if rpc && req.URL.Path == pbconnect.WhistleServicePullProcedure {
			ctx, cancel := context.WithCancel(req.Context())
			defer cancel()
			stop := context.AfterFunc(r.drain, cancel)
			defer stop()
			req = req.WithContext(ctx)
		}
		next.ServeHTTP(w, req)
	})
}

// RegisterWorkers installs this Runtime in a host-owned pool before Run.
// workers is the host pool's unchanged configured Workers count.
// A failed registration requires discarding the unstarted pool.
func (r *Runtime) RegisterWorkers(pool *workerpool.Pool, workers int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drain.Err() != nil {
		return errDraining
	}
	if pool == nil || workers < 1 || r.run != nil || r.borrowed != nil {
		return errors.New("invalid or duplicate Whistle pool")
	}
	if err := r.service.RegisterWorkers(pool, workers); err != nil {
		return err
	}
	r.borrowed = pool
	return nil
}

// ReleaseAssignments hands off this host's native Assignments. Call once
// with the remaining shutdown budget after the borrowed pool has joined
// and before Close. RunWorkers handles its own shutdown.
func (r *Runtime) ReleaseAssignments(ctx context.Context) error {
	return r.service.ReleaseAssignments(ctx)
}

// RunWorkers blocks until the workers exit. Monitor the result, including
// an unexpected nil return. Only one run may be active at a time.
func (r *Runtime) RunWorkers(ctx context.Context) error {
	r.mu.Lock()
	if r.drain.Err() != nil {
		r.mu.Unlock()
		return errDraining
	}
	if r.run != nil || r.borrowed != nil {
		r.mu.Unlock()
		return errors.New("Whistle workers already running")
	}
	if err := ctx.Err(); err != nil {
		r.mu.Unlock()
		return err
	}
	child, cancel := context.WithCancel(ctx)
	r.run = &workerRun{ctx: child, cancel: cancel}
	r.active.Add(1)
	r.mu.Unlock()

	defer r.active.Done()
	err := r.service.RunWorkers(child)
	cancel()
	r.mu.Lock()
	r.run = nil
	r.mu.Unlock()
	return err
}

// Ready checks one continuous worker run and a storage ping. The host may
// impose a shorter deadline. Drain, cancellation and a restart invalidate
// even a successful in-flight ping.
func (r *Runtime) Ready(ctx context.Context) bool {
	return r.probe(ctx, true)
}

// StorageReady checks Hitch with a two-second limit for an RPC-only replica.
// A separate replica must supervise RunWorkers and check Ready for delivery.
func (r *Runtime) StorageReady(ctx context.Context) bool {
	return r.probe(ctx, false)
}

func (r *Runtime) probe(ctx context.Context, requireWorkers bool) bool {
	r.mu.Lock()
	run, borrowed := r.run, r.borrowed
	live := func() bool {
		if borrowed != nil {
			return r.borrowed == borrowed && borrowed.Ready()
		}
		return run != nil && r.run == run && run.ctx.Err() == nil && r.service.WorkersReady()
	}
	if r.drain.Err() != nil || ctx.Err() != nil || requireWorkers && !live() {
		r.mu.Unlock()
		return false
	}
	r.active.Add(1)
	r.mu.Unlock()
	defer r.active.Done()

	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	lifetime := r.drain
	if requireWorkers && run != nil {
		lifetime = run.ctx
	}
	stop := context.AfterFunc(lifetime, cancel)
	defer stop()
	err := r.service.Ping(probe)
	r.mu.Lock()
	defer r.mu.Unlock()
	return err == nil && probe.Err() == nil && r.drain.Err() == nil &&
		(!requireWorkers || live())
}

// Drain stops new RPCs, interrupts long polls and cancels the worker run.
// The host drains HTTP and handles blocked request bodies and response writes.
func (r *Runtime) Drain() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stop()
	if r.run != nil {
		r.run.cancel()
	}
}

// Close drains, waits for workers and probes, then closes the Direct Runtime
// once. Direct cancels pending broker calls and releases its Hitch client.
func (r *Runtime) Close() error {
	r.closeOnce.Do(func() {
		r.Drain()
		r.active.Wait()
		r.closeErr = r.service.Close()
	})
	return r.closeErr
}
