package health

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func request(t *testing.T, s *probeServer, path, method string) int {
	t.Helper()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	if w.Body.Len() != 0 || w.Header().Get("Cache-Control") != "no-store" || (w.Code == 405 && w.Header().Get("Allow") != "GET, HEAD") {
		t.Fatalf("%s %s: response %v %q", method, path, w.Header(), w.Body.String())
	}
	return w.Code
}

func TestProbeContract(t *testing.T) {
	data, err := os.ReadFile("testdata/health.tsv")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 60 {
		t.Fatal(len(lines))
	}
	for _, line := range lines {
		var path, method string
		var drain, healthy bool
		var want int
		if n, err := fmt.Sscan(line, &path, &method, &drain, &healthy, &want); err != nil || n != 5 {
			t.Fatal(line)
		}
		var calls atomic.Int32
		s := newServer(Config{Check: func(ctx context.Context) bool {
			calls.Add(1)
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 2*time.Second {
				t.Error("unbounded check")
			}
			return healthy
		}})
		if drain {
			s.Drain()
		}
		got := request(t, s, path, method)
		check := path == "/readyz" && method != "POST" && !drain
		if got != want || (calls.Load() == 1) != check {
			t.Fatalf("%s: HTTP %d after %d checks", line, got, calls.Load())
		}
	}
}

func TestCheckLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var active, healthy atomic.Bool
		var calls atomic.Int32
		release := make(chan struct{})
		s := newServer(Config{Active: active.Load, Check: func(ctx context.Context) bool {
			calls.Add(1)
			select {
			case <-release:
				return healthy.Load()
			case <-ctx.Done():
				return true
			}
		}})
		check := func(status int, n int32) {
			t.Helper()
			if got := request(t, s, "/readyz", "GET"); got != status || calls.Load() != n {
				t.Fatalf("HTTP %d after %d checks, want %d after %d", got, calls.Load(), status, n)
			}
		}
		check(503, 0)
		active.Store(true)
		healthy.Store(true)
		results := make(chan int, 10)
		for range cap(results) {
			go func() { results <- request(t, s, "/readyz", "GET") }()
		}
		synctest.Wait()
		if calls.Load() != 1 || request(t, s, "/livez", "GET") != 204 {
			t.Fatal("overlapping checks or blocked liveness")
		}
		time.Sleep(2 * time.Second)
		for range cap(results) {
			if <-results != 503 {
				t.Fatal("late success")
			}
		}
		close(release)
		synctest.Wait()
		check(503, 1)
		time.Sleep(time.Second)
		check(204, 2)
		active.Store(false)
		check(503, 2)
		active.Store(true)
		healthy.Store(false)
		time.Sleep(time.Second)
		check(503, 3)
		healthy.Store(true)
		time.Sleep(time.Second)
		check(204, 4)
		s.Drain()
		check(503, 4)
		if request(t, s, "/livez", "HEAD") != 204 {
			t.Fatal("drain affected liveness")
		}
	})
}

func TestDrainCancelsCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newServer(Config{Check: func(ctx context.Context) bool { <-ctx.Done(); return true }})
		done := make(chan int, 1)
		go func() { done <- request(t, s, "/readyz", "GET") }()
		synctest.Wait()
		at := time.Now()
		s.Drain()
		if <-done != 503 || time.Since(at) != 0 {
			t.Fatal("drain waited for the deadline or returned success")
		}
	})
}

func TestPrivateListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()
	if err := Run(t.Context(), addr, Config{}, func(context.Context) error { t.Error("service started despite bind failure"); return nil }); err == nil {
		t.Fatal("ignored bind failure")
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	stopped := errors.New("service stopped")
	err = Run(t.Context(), addr, Config{Active: func() bool { return true }}, func(ctx context.Context) error {
		client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}}
		defer client.CloseIdleConnections()
		for path, want := range map[string]int{"/readyz": 204, "/livez": 204, "/metrics": 404, "/%72eadyz": 404, "//livez": 404} {
			resp, err := client.Get("http://" + addr + path)
			if err != nil {
				return err
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || len(body) != 0 || resp.StatusCode != want || resp.Header.Get("Cache-Control") != "no-store" {
				return fmt.Errorf("unexpected response at %s: %v, %d %q", path, err, resp.StatusCode, body)
			}
		}
		return stopped
	})
	if !errors.Is(err, stopped) {
		t.Fatal(err)
	}
}
