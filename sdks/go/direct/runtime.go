// Package direct hosts Whistle in a trusted Go process. Open connects to
// Hitch. RunWorkers and serving a Connect handler are explicit host choices.
package direct

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/anaregdesign/camp/workerpool"
	"github.com/prometheus/client_golang/prometheus"

	hitch "github.com/anaregdesign/hitch/sdk"
	sdk "github.com/anaregdesign/whistle/sdks/go"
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
	receive   storage.OpenReceiver
	brokers   map[string]*broker.Broker
	active    sync.WaitGroup
	pool      *workerpool.Pool
	service   *connectapi.Service
	metrics   *metrics.Metrics
	mu        sync.Mutex
	closed    bool
	released  bool
	scrape    bool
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
	m := metrics.New(c.MetricsClientURIs)
	brokers := make(map[string]*broker.Broker, len(cfg))
	stores := map[string]*hitchstore.Store{}
	consumer := c.ConsumerID
	if consumer == "" {
		consumer = "whistle-" + rand.Text()
	}
	control := hitchstore.Controls(client, consumer, stores)
	for _, ns := range cfg {
		space, err := client.Keyspace(ns.keyspace)
		if err != nil {
			client.Close()
			return nil, err
		}
		defs, err := ns.bindings(ctx, space)
		if err != nil {
			client.Close()
			return nil, err
		}
		bindings := map[string]broker.Binding{}
		for id, d := range defs {
			bindings[id] = broker.Binding{Partitions: d.Partitions, Revision: d.Revision}
		}
		native := hitchstore.New(space, defs)
		stores[ns.keyspace] = native
		var store storage.Store = native
		if m != nil {
			store = m.Store(store, ns.namespace)
		}
		b, err := broker.Configured(ctx, store, ns.namespace, ns.topics, bindings, control)
		if err != nil {
			client.Close()
			return nil, err
		}
		if m != nil {
			b.EnableMetrics(prometheus.WrapRegistererWith(prometheus.Labels{"namespace": ns.namespace}, m.Registry))
		}
		brokers[ns.namespace] = b
	}
	return &Runtime{client: client, receive: hitchstore.SubscribeMany(client), brokers: brokers, service: connectapi.New(brokers, m), metrics: m}, nil
}

// NewClient binds the trusted host's asserted client URI to a Direct client.
// The host authenticates the caller. The broker checks grants on every call.
func (r *Runtime) NewClient(caller, namespace string) (*sdk.Client, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errClosed
	}
	if !identity.Valid(caller) {
		return nil, errors.New("invalid client URI")
	}
	if r.brokers[namespace] == nil {
		return nil, broker.ErrInvalid
	}
	return sdk.NewServiceClient(r.service.Local(caller), namespace)
}

// Handler returns the RPC prefix and handler for a host-owned ServeMux.
// Serve with TLS 1.3 and client certificate verification. A request without
// a verified client URI cannot access RPCs.
func (r *Runtime) Handler() (string, http.Handler) { return r.service.Handler() }

// Metrics returns the protected scrape handler or nil if disabled. Obtain it
// before registering workers only when mounting a scrape endpoint; this enables
// queue sampling for that worker run. Worker-only hosts must not call Metrics.
func (r *Runtime) Metrics() http.Handler {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.metrics == nil {
		return nil
	}
	r.scrape = true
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

// RegisterWorkers borrows a host pool. Pass its unchanged configured Workers
// count. Call before Run. Discard the pool on any registration failure.
// The host owns its lifecycle and drain order.
func (r *Runtime) RegisterWorkers(pool *workerpool.Pool, workers int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.register(context.Background(), pool, workers)
}

// register gates callbacks by generation. Close joins even a callback in a
// borrowed pool without canceling other products or admitting late callbacks.
func (r *Runtime) register(ctx context.Context, pool *workerpool.Pool, workers int) error {
	if r.closed {
		return errClosed
	}
	if pool == nil || workers < 1 || r.stop != nil {
		return errors.New("invalid or duplicate Whistle worker pool")
	}
	lifetime, cancel := context.WithCancel(ctx)
	register := func(t workerpool.Task) error {
		step := t.Step
		t.Step = func(ctx context.Context) workerpool.Result {
			r.mu.Lock()
			if r.closed || lifetime.Err() != nil {
				r.mu.Unlock()
				return workerpool.Result{}
			}
			r.active.Add(1)
			r.mu.Unlock()
			defer r.active.Done()
			child, stop := context.WithCancel(ctx)
			defer stop()
			unhook := context.AfterFunc(lifetime, stop)
			defer unhook()
			return step(child)
		}
		return pool.Register(t)
	}
	permits := broker.NewPushPermits(workers)
	for _, b := range r.brokers {
		if err := b.Register(pool, register, permits, r.scrape); err != nil {
			cancel()
			return err
		}
	}
	if err := broker.RegisterReceiver(pool, r.brokers, r.receive, register); err != nil {
		cancel()
		return err
	}
	r.pool = pool
	r.stop = cancel
	return nil
}

// RunWorkers runs a dedicated pool until cancellation or Close. Standalone
// servers register the same tasks as hosts sharing one pool across products.
func (r *Runtime) RunWorkers(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	limits := workerpool.DefaultLimits()
	pool, err := workerpool.New(limits)
	if err != nil {
		return err
	}
	r.mu.Lock()
	if err = r.register(context.WithoutCancel(ctx), pool, limits.Workers); err != nil {
		r.mu.Unlock()
		return err
	}
	stop := r.stop
	r.stop = func() { pool.Drain(); stop() }
	r.done = make(chan struct{})
	r.mu.Unlock()
	err = r.runDedicated(ctx, pool)
	r.mu.Lock()
	stop()
	close(r.done)
	r.pool = nil
	r.done = nil
	r.stop = nil
	r.mu.Unlock()
	return err
}

// Reclaim unused join time for conditional release without extending
// the nine-second dedicated cleanup budget.
func cleanupDeadline(start time.Time) time.Time { return start.Add(9 * time.Second) }

// runDedicated separates shutdown from cancellation of admitted steps.
// Closing Direct itself can still interrupt a blocked step with Drain.
func (r *Runtime) runDedicated(ctx context.Context, pool *workerpool.Pool) error {
	done := make(chan error, 1)
	go func() { done <- pool.Run(context.WithoutCancel(ctx)) }()
	select {
	case err := <-done:
		if errors.Is(err, workerpool.ErrStopped) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	started := time.Now()
	pool.Quiesce()
	drain, cancel := context.WithDeadline(context.WithoutCancel(ctx), started.Add(7*time.Second))
	defer cancel()
	select {
	case err := <-done:
		if errors.Is(err, workerpool.ErrStopped) {
			return nil
		}
		if err != nil {
			return err
		}
	case <-drain.Done():
		pool.Drain()
		slog.Warn("Whistle worker drain timed out, leaving Assignments to expire")
		return <-done
	}
	handoff, stop := context.WithDeadline(context.WithoutCancel(ctx), cleanupDeadline(started))
	defer stop()
	if err := broker.ReleaseAssignments(handoff, r.brokers); err != nil {
		slog.Warn("Whistle Assignment release unconfirmed, relying on expiry")
	}
	return nil
}

// ReleaseAssignments attempts one bounded cleanup pass for a borrowed pool.
// Stop admission, join the pool, call this with the remaining shutdown
// budget and then Close. A failed or skipped handoff recovers by expiry.
func (r *Runtime) ReleaseAssignments(ctx context.Context) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errClosed
	}
	if r.pool == nil || r.done != nil || r.released {
		r.mu.Unlock()
		return errors.New("expected an unreleased host worker pool")
	}
	select {
	case <-r.pool.Done():
	default:
		r.mu.Unlock()
		return errors.New("Whistle workers have not joined")
	}
	r.released = true
	r.active.Add(1)
	r.mu.Unlock()
	defer r.active.Done()
	if _, bounded := ctx.Deadline(); !bounded {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, 2*time.Second)
		defer stop()
	}
	return broker.ReleaseAssignments(ctx, r.brokers)
}

// WorkersReady reports whether every task was registered and that pool
// is active. A storage probe remains the responsibility of the host.
func (r *Runtime) WorkersReady() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.closed && r.pool != nil && r.pool.Ready()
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
		r.active.Wait()
		if r.client != nil {
			r.client.Close()
		}
	})
	return nil
}
