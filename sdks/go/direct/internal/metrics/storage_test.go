package metrics

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

type fakeStore struct {
	storage.Store
	failure error
	applies int
}

func (f *fakeStore) Apply(context.Context, storage.Change) error {
	f.applies++
	return f.failure
}

func (f *fakeStore) Release(context.Context, storage.Scope, string, uint64) error {
	return f.failure
}

func TestStorageMeasurements(t *testing.T) {
	m := New([]string{"spiffe://test/metrics"})
	f := new(fakeStore)
	store := m.Store(f, "flint")
	change := storage.Change{Writes: map[string][]byte{"private": []byte("payload"), "delete": nil}}
	ctx := context.WithValue(t.Context(), methodKey{}, "Publish")
	if err := store.Apply(ctx, change); err != nil {
		t.Fatal(err)
	}
	failures := map[string]error{
		"conflict": storage.ErrConflict, "unknown": storage.ErrUnknown, "full": storage.ErrFull,
		"deadline_exceeded": context.DeadlineExceeded, "canceled": context.Canceled, "error": errors.New("private detail"),
	}
	for _, err := range failures {
		f.failure = fmt.Errorf("secret: %w", err)
		if got := store.Apply(t.Context(), change); got != f.failure {
			t.Fatalf("storage failure changed: %v", got)
		}
	}
	f.failure = storage.ErrUnknown
	if err := store.Release(t.Context(), storage.Scope{Topic: "private"}, "secret", 7); !errors.Is(err, storage.ErrUnknown) {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	m.scrape.ServeHTTP(w, r)
	if f.applies != 1+len(failures) {
		t.Fatalf("unexpected storage calls: %d", f.applies)
	}
	body := w.Body.String()
	for _, s := range []string{"private", "secret", "payload", `whistle_storage_mutations_total{namespace="flint",source="background"}`} {
		if strings.Contains(body, s) {
			t.Errorf("unexpected %q in metrics", s)
		}
	}
	want := []string{
		`whistle_storage_operations_total{namespace="flint",operation="release",result="unknown",source="background"} 1`,
		`whistle_storage_mutations_total{namespace="flint",source="Publish"} 2`,
		`whistle_storage_operations_total{namespace="flint",operation="apply",result="ok",source="Publish"} 1`,
		`whistle_storage_operation_duration_seconds_count{namespace="flint",operation="apply",source="background"} 6`,
	}
	for result := range failures {
		want = append(want, fmt.Sprintf(`whistle_storage_operations_total{namespace="flint",operation="apply",result="%s",source="background"} 1`, result))
	}
	for _, s := range want {
		if !strings.Contains(body, s+"\n") {
			t.Errorf("missing sample %s", s)
		}
	}
}

func TestDirectMethodLabel(t *testing.T) {
	ctx := WithDirectMethod(t.Context(), "/whistle.v1.WhistleService/Publish")
	if source(ctx) != "Publish" || source(t.Context()) != "background" {
		t.Error("Direct storage calls must preserve method attribution")
	}
}
