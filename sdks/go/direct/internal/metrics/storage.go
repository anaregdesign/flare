package metrics

import (
	"context"
	"errors"
	"time"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
)

type measuredStore struct {
	store    storage.Store
	calls    *prometheus.CounterVec
	duration *prometheus.HistogramVec
	writes   *prometheus.CounterVec
}

// Store measures the broker's storage interface. A single Apply can include
// preparation and reconciliation, and one Scan can cross several shards.
func (m *Metrics) Store(store storage.Store, namespace string) storage.Store {
	s := &measuredStore{
		store: store,
		calls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "whistle_storage_operations_total", Help: "Completed storage calls by caller, operation and result.",
		}, []string{"source", "operation", "result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "whistle_storage_operation_duration_seconds", Help: "Storage call time including waits, retries and reconciliation.",
			Buckets: []float64{.0001, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}, []string{"source", "operation"}),
		writes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "whistle_storage_mutations_total", Help: "Keys written or deleted by confirmed successful Apply calls.",
		}, []string{"source"}),
	}
	prometheus.WrapRegistererWith(prometheus.Labels{"namespace": namespace}, m.Registry).MustRegister(s.calls, s.duration, s.writes)
	return s
}

func source(ctx context.Context) string {
	if method, ok := ctx.Value(methodKey{}).(string); ok {
		return method
	}
	return "background"
}

func result(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, storage.ErrConflict):
		return "conflict"
	case errors.Is(err, storage.ErrFull):
		return "full"
	case errors.Is(err, storage.ErrUnknown):
		return "unknown"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	default:
		return "error"
	}
}

func (s *measuredStore) observe(ctx context.Context, op string, start time.Time, err error) {
	elapsed := time.Since(start).Seconds()
	caller := source(ctx)
	s.duration.WithLabelValues(caller, op).Observe(elapsed)
	s.calls.WithLabelValues(caller, op, result(err)).Inc()
}

func (s *measuredStore) Get(ctx context.Context, key string) (storage.Record, error) {
	start := time.Now()
	row, err := s.store.Get(ctx, key)
	s.observe(ctx, "get", start, err)
	return row, err
}

func (s *measuredStore) Scan(ctx context.Context, prefix, after string, limit int) ([]storage.Record, error) {
	start := time.Now()
	rows, err := s.store.Scan(ctx, prefix, after, limit)
	s.observe(ctx, "scan", start, err)
	return rows, err
}

func (s *measuredStore) Apply(ctx context.Context, change storage.Change) error {
	start := time.Now()
	err := s.store.Apply(ctx, change)
	s.observe(ctx, "apply", start, err)
	if err == nil {
		s.writes.WithLabelValues(source(ctx)).Add(float64(len(change.Writes)))
	}
	return err
}

func (s *measuredStore) Receive(ctx context.Context, scope storage.Scope, owner string, observe func(uint64)) (storage.Frame, error) {
	start := time.Now()
	frame, err := s.store.Receive(ctx, scope, owner, observe)
	s.observe(ctx, "receive", start, err)
	return frame, err
}

func (s *measuredStore) Inspect(ctx context.Context, scope storage.Scope) (storage.Progress, error) {
	start := time.Now()
	progress, err := s.store.Inspect(ctx, scope)
	s.observe(ctx, "inspect", start, err)
	return progress, err
}

func (s *measuredStore) Release(ctx context.Context, scope storage.Scope, owner string, epoch uint64) error {
	start := time.Now()
	err := s.store.Release(ctx, scope, owner, epoch)
	s.observe(ctx, "release", start, err)
	return err
}

func (s *measuredStore) Ack(ctx context.Context, scope storage.Scope, owner string, token []byte) error {
	start := time.Now()
	err := s.store.Ack(ctx, scope, owner, token)
	s.observe(ctx, "ack", start, err)
	return err
}
