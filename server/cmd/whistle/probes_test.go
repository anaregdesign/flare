package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProbeContract(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			ctx, drain := context.WithCancel(t.Context())
			defer drain()
			var pingCtx context.Context
			var failure error
			var drainInPing bool
			calls := 0
			h := http.NewServeMux()
			addProbes(h, func(ctx context.Context) bool {
				calls++
				pingCtx = ctx
				deadline, ok := ctx.Deadline()
				if !ok || time.Until(deadline) > 2*time.Second {
					t.Error("unbounded readiness ping")
				}
				if drainInPing {
					drain()
				}
				return failure == nil
			})
			check := func(path string, want, wantPings int) {
				t.Helper()
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, method, path, nil))
				if w.Code != want || w.Body.Len() != 0 || w.Header().Get("Cache-Control") != "no-store" || calls != wantPings {
					t.Errorf("%s returned %d, body %q, cache %q, pings %d", path, w.Code, w.Body.String(), w.Header().Get("Cache-Control"), calls)
				}
			}
			check("/livez", http.StatusNoContent, 0)
			check("/readyz", http.StatusNoContent, 1)
			if pingCtx == nil || !errors.Is(pingCtx.Err(), context.Canceled) {
				t.Fatal("missing or uncanceled readiness ping")
			}
			failure = errors.New("secret storage failure")
			check("/readyz", http.StatusServiceUnavailable, 2)
			check("/livez", http.StatusNoContent, 2)
			failure = nil
			drainInPing = true
			check("/readyz", http.StatusServiceUnavailable, 3)
			check("/readyz", http.StatusServiceUnavailable, 3)
			check("/livez", http.StatusNoContent, 3)
		})
	}
}
