package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProbes(t *testing.T) {
	var pingCtx context.Context
	var failure error
	h := http.NewServeMux()
	addProbes(h, func(ctx context.Context) error {
		pingCtx = ctx
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 2*time.Second {
			t.Error("unbounded readiness ping")
		}
		return failure
	})
	check := func(path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want || w.Body.Len() != 0 {
			t.Fatalf("%s returned %d, %q", path, w.Code, w.Body.String())
		}
	}
	check("/livez", http.StatusNoContent)
	if pingCtx != nil {
		t.Fatal("liveness contacted storage")
	}
	check("/readyz", http.StatusNoContent)
	if pingCtx == nil || !errors.Is(pingCtx.Err(), context.Canceled) {
		t.Fatal("missing or uncanceled readiness ping")
	}
	failure = errors.New("secret storage failure")
	check("/readyz", http.StatusServiceUnavailable)
	check("/livez", http.StatusNoContent)
}
