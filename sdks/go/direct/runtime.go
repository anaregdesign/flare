// Package direct hosts Whistle in a trusted Go process. Open connects to
// Hitch. RunWorkers and serving a Connect handler are explicit host choices.
package direct

import (
	"context"
	"errors"
	"net/http"
	"sync"

	hitch "github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/connectapi"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/hitchstore"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/identity"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/metrics"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Runtime owns its Hitch connection, admission pools and optional workers.
// Clients share one runtime. Do not copy a Runtime.
type Runtime struct {
	client    *hitch.Client
	broker    *broker.Broker
	service   *connectapi.Service
	metrics   *metrics.Metrics
	mu        sync.Mutex
	closed    bool
	closeOnce sync.Once
	stop      context.CancelFunc
	done      chan struct{}
}

var errClosed = errors.New("Whistle runtime closed")

// Open checks the bootstrap policy and live Groups and initializes or checks
// the routing manifest. ctx bounds startup only. No listener or worker starts.
func Open(ctx context.Context, c Config) (*Runtime, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg, err := c.prepare()
	if err != nil {
		return nil, err
	}
	client, err := hitch.NewDirectClient(c.Hitch)
	if err != nil {
		return nil, err
	}
	space, err := client.Keyspace(c.Keyspace)
	if err != nil {
		client.Close()
		return nil, err
	}
	var store storage.Store = hitchstore.New(space, cfg.digest)
	m := metrics.New(c.MetricsClientURIs)
	if m != nil {
		store = m.Store(store)
	}
	b, err := broker.New(ctx, store, cfg.topics)
	if err != nil {
		client.Close()
		return nil, err
	}
	if m != nil {
		b.EnableMetrics(m.Registry)
	}
	return &Runtime{client: client, broker: b, service: connectapi.New(b, m), metrics: m}, nil
}

// NewClient binds the trusted host's asserted client URI to a Direct client.
// The host authenticates the caller. The broker checks grants on every call.
func (r *Runtime) NewClient(caller string) (*sdk.Client, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errClosed
	}
	if !identity.Valid(caller) {
		return nil, errors.New("invalid client URI")
	}
	return sdk.NewServiceClient(r.service.Local(caller))
}

// Handler returns the RPC prefix and handler for a host-owned ServeMux.
// Serve with TLS 1.3 and client certificate verification. A request without
// a verified client URI cannot access RPCs.
func (r *Runtime) Handler() (string, http.Handler) { return r.service.Handler() }

// Metrics returns the protected scrape handler or nil if disabled.
func (r *Runtime) Metrics() http.Handler {
	if r.metrics == nil {
		return nil
	}
	return r.metrics
}

// Ping checks storage readiness under the host's deadline.
func (r *Runtime) Ping(ctx context.Context) error {
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return errClosed
	}
	return r.client.Ping(ctx)
}

// RunWorkers serves Pull and Push progress, expiry, scheduled work, retries
// and ticks. It blocks until cancellation or Close and returns after joining
// every worker. Only one invocation per runtime may run at a time.
func (r *Runtime) RunWorkers(ctx context.Context) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errClosed
	}
	if r.stop != nil {
		r.mu.Unlock()
		return errors.New("Whistle workers already running")
	}
	if err := ctx.Err(); err != nil {
		r.mu.Unlock()
		return err
	}
	workers, cancel := context.WithCancel(ctx)
	r.stop = cancel
	r.done = make(chan struct{})
	r.mu.Unlock()
	r.broker.Run(workers)
	cancel()
	r.mu.Lock()
	close(r.done)
	r.stop = nil
	r.mu.Unlock()
	return nil
}

// Close cancels workers and pending calls, waits for them to return, then
// releases the owned Hitch client. Repeated calls are safe.
func (r *Runtime) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		done := r.done
		if r.stop != nil {
			r.stop()
		}
		r.mu.Unlock()
		r.service.Close()
		if done != nil {
			<-done
		}
		r.client.Close()
	})
	return nil
}
