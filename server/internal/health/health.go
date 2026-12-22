// Package health serves anonymous liveness and readiness on a private listener.
package health

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// Config predicates must be concurrency-safe. Omitted predicates succeed.
type Config struct {
	Active func() bool                // Local admission gate, checked even on cache hits.
	Check  func(context.Context) bool // Must respect cancellation and the deadline.
}

type result struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	ok     bool
	until  time.Time
}

// probeServer owns one HTTP listener and at most one outstanding check.
type probeServer struct {
	cfg      Config
	http     *http.Server
	mu       sync.Mutex
	draining bool
	last     *result
}

// newServer builds a Server without opening a listener.
func newServer(cfg Config) *probeServer {
	s := &probeServer{cfg: cfg}
	s.http = &http.Server{
		Handler: s, DisableGeneralOptionsHandler: true,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second,
		WriteTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4096,
	}
	return s
}

func (s *probeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	path := r.URL.EscapedPath()
	switch {
	case path != "/readyz" && path != "/livez":
		w.WriteHeader(http.StatusNotFound)
	case r.Method != http.MethodGet && r.Method != http.MethodHead:
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
	case path == "/readyz" && !s.ready(r.Context()):
		w.WriteHeader(http.StatusServiceUnavailable)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func passes(f func() bool) bool { return f == nil || f() }

func (s *probeServer) ready(ctx context.Context) bool {
	if !passes(s.cfg.Active) || ctx.Err() != nil {
		return false
	}
	r, allowed := s.acquire()
	if !allowed {
		return false
	}
	if r != nil {
		select {
		case <-ctx.Done():
			return false
		case <-r.ctx.Done():
			// Completion also releases the timer. Only published results count.
			select {
			case <-r.done:
			default:
				return false
			}
		case <-r.done:
		}
		if !r.ok {
			return false
		}
	}
	if !passes(s.cfg.Active) || ctx.Err() != nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.draining
}

func (s *probeServer) acquire() (*result, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining || s.cfg.Check == nil {
		return nil, !s.draining
	}
	if r := s.last; r != nil {
		select {
		case <-r.done:
			if time.Now().Before(r.until) {
				return r, true
			}
		default:
			return r, true
		}
	}
	// A single request's cancellation must not interrupt other waiters.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	r := &result{ctx: ctx, cancel: cancel, done: make(chan struct{})}
	s.last = r
	go func() {
		defer cancel()
		ok := s.cfg.Check(ctx)
		deadline, _ := ctx.Deadline()
		now := time.Now()
		r.ok = ok && ctx.Err() == nil && now.Before(deadline)
		r.until = now.Add(time.Second)
		close(r.done)
	}()
	return r, true
}

// Serve on the dedicated listener until shutdown or failure.
func (s *probeServer) serve(ln net.Listener) error {
	err := s.http.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Drain irreversibly closes readiness admission and cancels any shared check.
func (s *probeServer) Drain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.draining = true
	if s.last != nil {
		s.last.cancel()
	}
}

// After Drain, shutdown waits for both HTTP handlers and the check to stop.
func (s *probeServer) shutdown(ctx context.Context) error {
	err := s.http.Shutdown(ctx)
	s.mu.Lock()
	r := s.last
	s.mu.Unlock()
	if r != nil {
		select {
		case <-r.done:
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
	return err
}

// Run supervises a service and an optional health listener. Bind the service
// first or use Active to gate startup. The caller owns check dependencies
// until Run returns. The service must stop when its context is canceled.
func Run(ctx context.Context, addr string, cfg Config, run func(context.Context) error) error {
	if addr == "" {
		return run(ctx)
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	p := newServer(cfg)
	service, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	probeDone, serviceDone := make(chan error, 1), make(chan error, 1)
	go func() { probeDone <- p.serve(ln) }()
	go func() { serviceDone <- run(service) }()
	select {
	case <-ctx.Done():
	case err = <-probeDone:
		probeDone = nil
	case err = <-serviceDone:
		serviceDone = nil
	}
	p.Drain()
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	err = errors.Join(err, p.shutdown(shutdown))
	if probeDone != nil {
		err = errors.Join(err, <-probeDone)
	}
	if serviceDone != nil {
		err = errors.Join(err, <-serviceDone)
	}
	return err
}
