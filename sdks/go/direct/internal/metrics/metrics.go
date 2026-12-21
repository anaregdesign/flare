// Package metrics instruments one Whistle process. The registry and its scrape
// handler are private to the server, independent of prometheus.DefaultRegisterer.
package metrics

import (
	"context"
	"errors"
	"net/http"
	"path"
	"slices"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/identity"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry *prometheus.Registry
	readers  []string
	scrape   http.Handler
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	inFlight *prometheus.GaugeVec
	rejected *prometheus.CounterVec
}

// New returns nil when the operator has configured no scrape readers.
func New(readers []string) *Metrics {
	if len(readers) == 0 {
		return nil
	}
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		readers:  slices.Clone(readers),
		scrape:   promhttp.HandlerFor(reg, promhttp.HandlerOpts{MaxRequestsInFlight: 2}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "whistle_rpc_requests_total", Help: "Completed unary handlers by method and Connect result before response serialization.",
		}, []string{"method", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "whistle_rpc_duration_seconds", Help: "Unary handler time including Pull wait, excluding wire encoding.",
			Buckets: []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 15, 20, 25, 30, 60, 120},
		}, []string{"method"}),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "whistle_rpc_in_flight", Help: "Unary Connect handlers currently executing, including Pull wait.",
		}, []string{"method"}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "whistle_rpc_admission_rejections_total", Help: "Direct and Remote requests rejected because an admission pool was full.",
		}, []string{"pool", "reason"}),
	}
	reg.MustRegister(m.requests, m.duration, m.inFlight, m.rejected, collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	caller := identity.ClientIdentity(r.TLS)
	if caller == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if !slices.Contains(m.readers, caller) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	m.scrape.ServeHTTP(w, r)
}

// Pool observes the actual admission semaphore, including time decoding a
// request and writing the response. The returned counter records overflow.
func (m *Metrics) Pool(name string, slots <-chan struct{}) prometheus.Counter {
	labels := prometheus.Labels{"pool": name}
	m.Registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "whistle_rpc_admission_in_flight", Help: "Occupied slots in this RPC admission pool.", ConstLabels: labels,
		}, func() float64 { return float64(len(slots)) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "whistle_rpc_admission_capacity", Help: "Maximum concurrent requests in this RPC admission pool.", ConstLabels: labels,
		}, func() float64 { return float64(cap(slots)) }),
	)
	return m.rejected.WithLabelValues(name, "overloaded")
}

type methodKey struct{}

// WithDirectMethod attributes in-process storage calls to the same bounded
// method label as the generated RPC. Only pass generated procedure names.
func WithDirectMethod(ctx context.Context, procedure string) context.Context {
	return context.WithValue(ctx, methodKey{}, path.Base(procedure))
}

func (m *Metrics) Intercept(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
		// Spec comes from the generated Connect handler, never a raw URL.
		method := path.Base(request.Spec().Procedure)
		active := m.inFlight.WithLabelValues(method)
		active.Inc()
		defer active.Dec()
		start := time.Now()
		response, err := next(context.WithValue(ctx, methodKey{}, method), request)
		m.duration.WithLabelValues(method).Observe(time.Since(start).Seconds())
		m.requests.WithLabelValues(method, handlerCode(err)).Inc()
		return response, err
	}
}

// Connect may return ctx.Err() before dispatch. Its protocol layer translates
// these errors after the interceptor returns. Preserve explicit Connect codes.
func handlerCode(err error) string {
	if err == nil {
		return "ok"
	}
	var rpcErr *connect.Error
	switch {
	case errors.As(err, &rpcErr):
		code := rpcErr.Code()
		if code >= connect.CodeCanceled && code <= connect.CodeUnauthenticated {
			return code.String()
		}
	case errors.Is(err, context.Canceled):
		return connect.CodeCanceled.String()
	case errors.Is(err, context.DeadlineExceeded):
		return connect.CodeDeadlineExceeded.String()
	}
	return connect.CodeUnknown.String()
}
