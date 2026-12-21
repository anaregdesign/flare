// Package metrics instruments one Whistle process. The registry and its scrape
// handler are private to the server, independent of prometheus.DefaultRegisterer.
package metrics

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"path"
	"time"

	"connectrpc.com/connect"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry *prometheus.Registry
	token    [sha256.Size]byte
	scrape   http.Handler
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	inFlight *prometheus.GaugeVec
	rejected *prometheus.CounterVec
}

// New returns nil when the operator has not provisioned a scrape credential.
func New(token string) *Metrics {
	if token == "" {
		return nil
	}
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		token:    sha256.Sum256([]byte("Bearer " + token)),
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
	auth := r.Header.Values("Authorization")
	if len(auth) == 1 {
		got := sha256.Sum256([]byte(auth[0]))
		if subtle.ConstantTimeCompare(got[:], m.token[:]) == 1 {
			m.scrape.ServeHTTP(w, r)
			return
		}
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	w.WriteHeader(http.StatusUnauthorized)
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
