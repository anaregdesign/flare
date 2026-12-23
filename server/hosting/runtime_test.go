package hosting

import (
	"context"
	_ "embed"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/camp/workerpool"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
)

//go:embed testdata/hosting.tsv
var vectors string

// Exercise the public lifecycle against a controllable storage ping and
// worker run. Real broker calls are covered in the public consumer fixture.
type testService struct {
	service
	run     func(context.Context) error
	ping    func(context.Context) error
	handler http.Handler
	metrics http.Handler
	closed  int
	workers int
}

func (s *testService) WorkersReady() bool { return true }
func (s *testService) Close() error       { s.closed++; return nil }
func (s *testService) Handler() (string, http.Handler) {
	return "/whistle.v1.WhistleService/", s.handler
}
func (s *testService) Metrics() http.Handler                { return s.metrics }
func (s *testService) Ping(ctx context.Context) error       { return s.ping(ctx) }
func (s *testService) RunWorkers(ctx context.Context) error { return s.run(ctx) }

func TestHostingLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rt *Runtime
		var svc *testService
		var exit chan struct{}
		var done chan error
		failed := errors.New("worker exited")
		count := 0
		for _, line := range strings.Split(strings.TrimSpace(vectors), "\n") {
			row := strings.Fields(line)
			if row[0] != "run" {
				continue
			}
			count++
			switch row[2] {
			case "open":
				svc = &testService{
					run: func(ctx context.Context) error {
						select {
						case <-ctx.Done():
							return nil
						case <-exit:
							return failed
						}
					},
					ping: func(ctx context.Context) error {
						deadline, ok := ctx.Deadline()
						if !ok || time.Until(deadline) > 2*time.Second {
							t.Error("unbounded Ping")
						}
						return nil
					},
				}
				rt = newRuntime(svc, nil)
				rt.Handler()
				if rt.Metrics() != nil {
					t.Fatal("disabled metrics must have no route")
				}
			case "start":
				exit = make(chan struct{})
				done = make(chan error, 1)
				go func() { done <- rt.RunWorkers(t.Context()) }()
				synctest.Wait()
			case "again", "blocked":
				if err := rt.RunWorkers(t.Context()); err == nil {
					t.Fatalf("accepted %s", line)
				}
			case "exit":
				close(exit)
				if !errors.Is(<-done, failed) {
					t.Fatal("worker exit lost")
				}
				done = nil
			case "drain":
				rt.Drain()
			case "close":
				if err := rt.Close(); err != nil || svc.closed != 1 {
					t.Fatalf("close: %v (%d)", err, svc.closed)
				}
				if done != nil {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
					done = nil
				}
			default:
				t.Fatal(line)
			}
			if got := rt.StorageReady(t.Context()); got != (row[4] == "true") {
				t.Fatalf("%s storage got %v", line, got)
			}
			if got := rt.Ready(t.Context()); got != (row[3] == "true") {
				t.Fatalf("%s got %v", line, got)
			}
		}
		if count != 17 {
			t.Fatal(count)
		}
	})
}

func TestReadyAcrossWorkerChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wait := func(ctx context.Context) error { <-ctx.Done(); return nil }
		s := &testService{run: wait, ping: wait}
		rt := newRuntime(s, nil)
		defer rt.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() { done <- rt.RunWorkers(ctx) }()
			synctest.Wait()
			return done
		}
		first := start(ctx)
		begin := time.Now()
		if rt.Ready(t.Context()) || time.Since(begin) != 2*time.Second {
			t.Fatal("accepted late ping")
		}
		s.ping = func(context.Context) error { return errors.New("unavailable") }
		if rt.Ready(t.Context()) {
			t.Fatal("accepted failed ping")
		}
		release := make(chan struct{})
		s.ping = func(context.Context) error { <-release; return nil }
		result := make(chan bool, 1)
		go func() { result <- rt.Ready(t.Context()) }()
		synctest.Wait()
		cancel()
		if rt.Ready(t.Context()) {
			t.Fatal("canceled worker still ready")
		}
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		second := start(t.Context())
		close(release)
		if <-result || !rt.Ready(t.Context()) {
			t.Fatal("old ping survived worker restart or fresh ping failed")
		}
		s.ping = func(context.Context) error { rt.Drain(); return nil }
		if rt.Ready(t.Context()) {
			t.Fatal("drain during ping")
		}
		if err := <-second; err != nil {
			t.Fatal(err)
		}
	})
}

func TestDrainAndConcurrentClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unary := make(chan struct{})
		release := make(chan struct{})
		var completed bool
		s := &testService{
			run: func(ctx context.Context) error {
				<-ctx.Done()
				<-release
				completed = true
				return nil
			},
			handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case pbconnect.WhistleServicePullProcedure:
					<-r.Context().Done()
				case pbconnect.WhistleServiceAckProcedure:
					<-unary
					if r.Context().Err() != nil {
						t.Error("interrupted Ack")
					}
				}
			}),
		}
		rt := newRuntime(s, nil)
		_, h := rt.Handler()
		call := func(path string) int {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, nil))
			return w.Code
		}
		go func() {
			if err := rt.RunWorkers(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		pull := make(chan int, 1)
		go func() { pull <- call(pbconnect.WhistleServicePullProcedure) }()
		ack := make(chan int, 1)
		go func() { ack <- call(pbconnect.WhistleServiceAckProcedure) }()
		synctest.Wait()
		rt.Drain()
		if <-pull != 200 || call(pbconnect.WhistleServicePublishProcedure) != 503 {
			t.Fatal("pending Pull or fresh RPC admission")
		}
		close(unary)
		if <-ack != 200 {
			t.Fatal("pending ACK failed")
		}
		var closers sync.WaitGroup
		for i := range 8 {
			closers.Go(func() {
				if err := rt.Close(); err != nil || !completed {
					t.Error("close before worker join", err)
				}
			})
			if i == 0 {
				synctest.Wait()
				if s.closed != 0 {
					t.Fatal("released Hitch before worker join")
				}
			}
		}
		close(release)
		closers.Wait()
		if s.closed != 1 {
			t.Fatalf("closed %d times", s.closed)
		}
	})
}

func TestStorageReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &testService{ping: func(ctx context.Context) error { <-ctx.Done(); return nil }}
		rt := newRuntime(s, nil)
		defer rt.Close()
		for _, limit := range []time.Duration{100 * time.Millisecond, 4 * time.Second} {
			ctx, cancel := context.WithTimeout(t.Context(), limit)
			start := time.Now()
			if rt.StorageReady(ctx) || time.Since(start) != min(limit, 2*time.Second) {
				t.Fatal("accepted late reply or ignored timeout")
			}
			cancel()
		}
		s.ping = func(context.Context) error { return errors.New("storage unavailable") }
		if rt.StorageReady(t.Context()) {
			t.Fatal("failed storage is ready")
		}
		s.ping = func(ctx context.Context) error { <-ctx.Done(); return nil }
		done := make(chan bool, 1)
		start := time.Now()
		go func() { done <- rt.StorageReady(t.Context()) }()
		synctest.Wait()
		rt.Drain()
		if <-done || !start.Equal(time.Now()) || rt.StorageReady(t.Context()) {
			t.Fatal("drain did not invalidate the probe immediately")
		}
	})
}

func (s *testService) RegisterWorkers(p *workerpool.Pool, workers int) error {
	s.workers = workers
	return p.Register(workerpool.Task{ID: "whistle", Step: func(context.Context) workerpool.Result { return workerpool.Result{} }})
}

func TestBorrowedReady(t *testing.T) {
	for _, stopDuringPing := range []bool{false, true} {
		p, err := workerpool.New(workerpool.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		service := &testService{ping: func(context.Context) error {
			if stopDuringPing {
				p.Drain()
			}
			return nil
		}}
		r := newRuntime(service, nil)
		if err = r.RegisterWorkers(p, workerpool.DefaultLimits().Workers); err != nil {
			t.Fatal(err)
		}
		if r.Ready(t.Context()) || r.RegisterWorkers(p, workerpool.DefaultLimits().Workers) == nil || r.RunWorkers(t.Context()) == nil {
			t.Fatal("unstarted or duplicate pool")
		}

		done := make(chan error, 1)
		go func() { done <- p.Run(t.Context()) }()
		<-p.Started()
		if r.Ready(t.Context()) == stopDuringPing {
			t.Fatal("stale pool readiness")
		}
		r.Drain()
		if r.Ready(t.Context()) || r.StorageReady(t.Context()) {
			t.Fatal("drained runtime ready")
		}
		if err = r.Close(); err != nil {
			t.Fatal(err)
		}
		if !stopDuringPing && !p.Ready() {
			t.Fatal("borrower closed pool")
		}
		p.Drain()
		if err = <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestWorkerCountForwarded(t *testing.T) {
	for _, workers := range []int{1, 2, 8} {
		limits := workerpool.DefaultLimits()
		limits.Workers = workers
		pool, err := workerpool.New(limits)
		if err != nil {
			t.Fatal(err)
		}
		s := &testService{}
		r := newRuntime(s, nil)
		if err := r.RegisterWorkers(pool, 0); err == nil || s.workers != 0 {
			t.Fatal("invalid worker count reached Direct")
		}
		if err := r.RegisterWorkers(pool, workers); err != nil || s.workers != workers {
			t.Fatalf("configured=%d forwarded=%d err=%v", workers, s.workers, err)
		}
	}
}
