package broker

import (
	"context"
	"strconv"
	"strings"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type brokerMetrics struct {
	pullWaits, pullWaitSeconds                       prometheus.Counter
	pullResponses                                    *prometheus.CounterVec
	publications, reservations, settlements, actions *prometheus.CounterVec
	workerRetries, maintenanceFailures, tickFailures *prometheus.CounterVec
	pushDuration                                     *prometheus.HistogramVec
	backlog, cleanupLag, oldestAge, queueSample      *prometheus.GaugeVec
	oldestDead, deadSample, oldestDue                *prometheus.GaugeVec
}

// EnableMetrics registers collectors once, before Run or any use of the broker.
// Labels come only from configured routes, bounded partitions and fixed outcomes.
func (b *Broker) EnableMetrics(reg prometheus.Registerer) {
	f := promauto.With(reg)
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return f.NewCounterVec(prometheus.CounterOpts{Namespace: "whistle", Name: name, Help: help}, labels)
	}
	gauge := func(name, help string, labels ...string) *prometheus.GaugeVec {
		return f.NewGaugeVec(prometheus.GaugeOpts{Namespace: "whistle", Name: name, Help: help}, labels)
	}
	scope := []string{"subscription", "lane", "partition"}
	b.metrics = &brokerMetrics{
		pullWaits: f.NewCounter(prometheus.CounterOpts{
			Name: "whistle_pull_waits_total", Help: "Completed pauses between Pull reservation attempts, including interrupted waits.",
		}),
		pullWaitSeconds: f.NewCounter(prometheus.CounterOpts{
			Name: "whistle_pull_wait_seconds_total", Help: "Elapsed time in Pull polling pauses, including interrupted waits.",
		}),
		pullResponses:       counter("pull_responses_total", "Successful broker Pull results.", "result"),
		publications:        counter("publications_total", "Confirmed Publish decisions.", "topic", "result"),
		reservations:        counter("delivery_reservations_total", "Live reservations confirmed for dispatch.", "subscription", "lane"),
		settlements:         counter("delivery_settlements_total", "Confirmed attempt closures excluding saved responses.", "subscription", "lane", "outcome", "reason"),
		actions:             counter("operator_actions_total", "Confirmed DLQ actions excluding saved responses.", "subscription", "action"),
		workerRetries:       counter("worker_retries_total", "Transport worker failures entering backoff.", scope...),
		tickFailures:        counter("tick_publish_failures_total", "Periodic publications without a confirmed result.", "topic"),
		maintenanceFailures: counter("maintenance_failures_total", "Failed maintenance scans and delayed work items.", "index"),
		pushDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "whistle_push_duration_seconds", Help: "Time in the HTTP Push sender, including credential acquisition.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 20, 30},
		}, []string{"subscription", "result"}),
		backlog:     gauge("queue_backlog", "Unsettled appended events.", scope...),
		cleanupLag:  gauge("queue_cleanup_lag", "Settled events awaiting native ACK.", scope...),
		oldestAge:   gauge("queue_oldest_age_seconds", "Physical oldest pending age at inspection, including cleanup lag.", scope...),
		queueSample: gauge("queue_sample_timestamp_seconds", "Last successful queue inspection, or zero before first success.", scope...),
		oldestDead:  gauge("dead_letter_oldest_timestamp_seconds", "Time of oldest open dead letter, or zero if none.", "subscription"),
		deadSample:  gauge("dead_letter_sample_timestamp_seconds", "Last successful dead-letter inspection, or zero before first success.", "subscription"),
		oldestDue:   gauge("maintenance_oldest_due_timestamp_seconds", "First due time at the last successful maintenance scan, or zero if empty.", "index"),
	}
	for _, s := range b.scopes {
		b.metrics.queueSample.WithLabelValues(b.scopeLabels(s)...)
	}
	for group := range b.routes {
		b.metrics.deadSample.WithLabelValues(group)
	}
}

func laneLabel(l pb.Lane) string {
	if l == redrive {
		return "redrive"
	}
	return "normal"
}

func (r route) laneFor(s storage.Scope) pb.Lane {
	if s.Topic == r.retry {
		return redrive
	}
	return normal
}

func (b *Broker) scopeLabels(s storage.Scope) []string {
	return []string{s.Group, laneLabel(b.routes[s.Group].laneFor(s)), strconv.FormatUint(uint64(s.Partition), 10)}
}

func (m *brokerMetrics) observePullWait(start time.Time) {
	m.pullWaitSeconds.Add(time.Since(start).Seconds())
	m.pullWaits.Inc()
}

func (m *brokerMetrics) observePublication(topic string, duplicate, conflict bool) {
	result := "accepted"
	if conflict {
		result = "conflict"
	} else if duplicate {
		result = "duplicate"
	}
	m.publications.WithLabelValues(topic, result).Inc()
}

func (m *brokerMetrics) observePush(group string, status int, reason pb.Reason, elapsed time.Duration) {
	result := "other"
	switch {
	case reason == pb.Reason_REASON_TRANSPORT_UNKNOWN:
		result = "transport_error"
	case status >= 200 && status < 600:
		result = strconv.Itoa(status/100) + "xx"
	}
	m.pushDuration.WithLabelValues(group, result).Observe(elapsed.Seconds())
}

// Sampling runs independently of scrapes and request admission. A single worker
// visits each scope once per round without fan-out, even during an outage.
func (b *Broker) sampleQueues(ctx context.Context) {
	interval := max(500*time.Millisecond, 15*time.Second/time.Duration(len(b.scopes)))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for _, s := range b.scopes {
			b.sampleQueue(ctx, s)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}
}

func (b *Broker) sampleQueue(ctx context.Context, s storage.Scope) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	r, m := b.routes[s.Group], b.metrics
	l := r.laneFor(s)
	if p, err := b.progress(ctx, r, l, s.Partition); err == nil {
		labels := b.scopeLabels(s)
		m.backlog.WithLabelValues(labels...).Set(float64(p.Backlog))
		m.cleanupLag.WithLabelValues(labels...).Set(float64(p.CleanupLag))
		m.oldestAge.WithLabelValues(labels...).Set(float64(p.OldestAgeMillis) / 1000)
		m.queueSample.WithLabelValues(labels...).Set(float64(b.now()) / 1000)
	}
	// One ordered index per Subscription covers all lanes and partitions.
	if l == normal && s.Partition == 0 {
		prefix := "dead/" + component(s.Group)
		if rows, err := b.store.Scan(ctx, prefix+"/", "", 1); err == nil {
			if ts, ok := firstTimestamp(prefix, rows); ok {
				m.oldestDead.WithLabelValues(s.Group).Set(ts)
				m.deadSample.WithLabelValues(s.Group).Set(float64(b.now()) / 1000)
			}
		}
	}
}

// Both timer and open dead-letter indexes are sorted by dueKey.
func firstTimestamp(prefix string, rows []storage.Record) (float64, bool) {
	if len(rows) == 0 {
		return 0, true
	}
	raw, _, ok := strings.Cut(strings.TrimPrefix(rows[0].Key, prefix+"/"), "/")
	ms, err := strconv.ParseInt(raw, 10, 64)
	return float64(ms) / 1000, ok && err == nil && ms > 0
}
