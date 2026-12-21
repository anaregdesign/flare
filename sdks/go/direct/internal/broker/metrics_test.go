package broker

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func checkMetric(t *testing.T, metric prometheus.Metric, want float64) {
	t.Helper()
	var v dto.Metric
	if err := metric.Write(&v); err != nil {
		t.Fatal(err)
	}
	got := v.GetCounter().GetValue() + v.GetGauge().GetValue() + float64(v.GetHistogram().GetSampleCount())
	if math.Abs(got-want) > 1e-8 {
		t.Errorf("%s %v: got %v, want %v", metric.Desc(), v.Label, got, want)
	}
}

func TestMetricsCountConfirmedDecisionsOnce(t *testing.T) {
	f := newFixture(t)
	reg := prometheus.NewPedanticRegistry()
	f.b.EnableMetrics(reg)
	m := f.b.metrics
	f.db.fail = storage.ErrConflict // successful retry inside update counts once
	f.publish("publisher-secret")
	if _, err := f.b.Publish(f.ctx, "publisher", message("publisher-secret")); err != nil {
		t.Fatal(err)
	}
	changed := message("publisher-secret")
	changed.Message.Data = []byte("different")
	if _, err := f.b.Publish(f.ctx, "publisher", changed); !errors.Is(err, ErrUsed) {
		t.Fatal(err)
	}
	for _, decision := range []string{"accepted", "duplicate", "conflict"} {
		checkMetric(t, m.publications.WithLabelValues("jobs", decision), 1)
	}

	dl := f.deadLetter(normal) // includes a replay of every Nack
	for range 2 {
		if _, err := f.b.Redrive(f.ctx, "mail-operator", redriveRequest(dl)); err != nil {
			t.Fatal(err)
		}
	}
	f.bind("mail", redrive)
	claim := f.pull("mail", redrive)
	f.db.fail = storage.ErrFull
	if _, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: claim.Receipt}); !errors.Is(err, storage.ErrFull) {
		t.Fatal(err)
	}
	f.ack(claim.Receipt)
	f.ack(claim.Receipt)

	checkMetric(t, m.reservations.WithLabelValues("mail", "normal"), 5)
	checkMetric(t, m.settlements.WithLabelValues("mail", "normal", "STATE_RETRY_WAITING", "REASON_INVALID_DATA"), 4)
	checkMetric(t, m.settlements.WithLabelValues("mail", "normal", "STATE_DEAD_LETTERED", "REASON_INVALID_DATA"), 1)
	checkMetric(t, m.actions.WithLabelValues("mail", "STATE_REDRIVE_QUEUED"), 1)
	checkMetric(t, m.settlements.WithLabelValues("mail", "redrive", "STATE_ACKNOWLEDGED", "REASON_UNSPECIFIED"), 1)

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		for _, sample := range family.Metric {
			for _, label := range sample.Label {
				v := label.GetValue()
				if strings.Contains(v, "secret") || strings.Contains(v, "operator") || strings.Contains(v, "worker") ||
					v == dl.DeadLetterId || v == dl.PublicationId || v == claim.Delivery.DeliveryId {
					t.Fatalf("unexpected label on %s", family.GetName())
				}
			}
		}
	}
}

func TestQueueMetricsAndMaintenance(t *testing.T) {
	f := newFixture(t)
	f.b.EnableMetrics(prometheus.NewRegistry())
	m, r := f.b.metrics, f.b.routes["mail"]
	s := r.lane(normal, 1)
	labels := []string{"mail", "normal", "1"}
	checkMetric(t, m.queueSample.WithLabelValues(labels...), 0)
	f.publish("one")
	f.bind("mail", normal)
	claim := f.pull("mail", normal)
	f.b.sampleQueue(f.ctx, s)
	checkMetric(t, m.backlog.WithLabelValues(labels...), 1)
	checkMetric(t, m.cleanupLag.WithLabelValues(labels...), 0)
	checkMetric(t, m.queueSample.WithLabelValues(labels...), float64(f.db.now)/1000)

	f.db.now = claim.Delivery.Deadline
	f.db.fail = storage.ErrFull
	f.b.sweep(f.ctx)
	checkMetric(t, m.maintenanceFailures.WithLabelValues("lease"), 1)
	checkMetric(t, m.oldestDue.WithLabelValues("lease"), float64(f.db.now)/1000)
	f.b.sweep(f.ctx)
	checkMetric(t, m.settlements.WithLabelValues("mail", "normal", "STATE_RETRY_WAITING", "REASON_LEASE_EXPIRED"), 1)
	f.db.now += 1000
	f.ack(f.pull("mail", normal).Receipt)
	f.b.sampleQueue(f.ctx, s)
	checkMetric(t, m.backlog.WithLabelValues(labels...), 0)
	checkMetric(t, m.cleanupLag.WithLabelValues(labels...), 1)

	last := f.db.now
	f.db.now += 1000
	f.db.next[s] = 2 // invalid progress must leave the previous sample intact
	f.b.sampleQueue(f.ctx, s)
	checkMetric(t, m.queueSample.WithLabelValues(labels...), float64(last)/1000)
	checkMetric(t, m.cleanupLag.WithLabelValues(labels...), 1)
}

func TestOldestOpenDeadLetter(t *testing.T) {
	f := newFixture(t)
	f.b.EnableMetrics(prometheus.NewRegistry())
	m := f.b.metrics
	f.publish("one")
	f.publish("two")
	first, second := f.deadLetter(normal), f.deadLetter(normal)
	for _, dl := range []*pb.DeadLetter{first, second} {
		f.b.sampleQueue(f.ctx, f.b.routes["mail"].lane(normal, 0))
		checkMetric(t, m.oldestDead.WithLabelValues("mail"), float64(dl.FailedAt)/1000)
		for range 2 {
			if _, err := f.b.Discard(f.ctx, "mail-operator", discardRequest(dl)); err != nil {
				t.Fatal(err)
			}
		}
	}
	f.b.sampleQueue(f.ctx, f.b.routes["mail"].lane(normal, 0))
	checkMetric(t, m.oldestDead.WithLabelValues("mail"), 0)
	checkMetric(t, m.deadSample.WithLabelValues("mail"), float64(f.db.now)/1000)
	checkMetric(t, m.actions.WithLabelValues("mail", "STATE_DISCARDED"), 2)
}

func TestPushMetrics(t *testing.T) {
	f := newFixture(t)
	f.db.rows = make(map[string]storage.Record)
	sub := &f.topics[0].Subscriptions[0]
	sender := &testSender{}
	sub.PullClientURI, sub.Push = "", sender
	f.restart()
	f.b.EnableMetrics(prometheus.NewRegistry())
	f.publish("one")
	f.bind("mail", normal)
	r, m := f.b.routes["mail"], f.b.metrics
	for _, tc := range []struct {
		status int
		err    error
		class  string
	}{
		{503, errors.New("private"), "5xx"},
		{0, context.DeadlineExceeded, "transport_error"},
		{204, nil, "2xx"},
	} {
		sender.status, sender.err = tc.status, tc.err
		claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "worker", nil)
		if err != nil || claim == nil {
			t.Fatalf("reserve failed: %v", err)
		}
		if _, err := f.b.send(f.ctx, r, claim); err != nil {
			t.Fatal(err)
		}
		checkMetric(t, m.pushDuration.WithLabelValues("mail", tc.class).(prometheus.Metric), 1)
		f.db.now += 2000
	}
	checkMetric(t, m.settlements.WithLabelValues("mail", "normal", "STATE_RETRY_WAITING", "REASON_HTTP_REJECTED"), 1)
	checkMetric(t, m.settlements.WithLabelValues("mail", "normal", "STATE_RETRY_WAITING", "REASON_TRANSPORT_UNKNOWN"), 1)
	checkMetric(t, m.settlements.WithLabelValues("mail", "normal", "STATE_ACKNOWLEDGED", "REASON_UNSPECIFIED"), 1)
}

func TestPullWaitMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.b.EnableMetrics(prometheus.NewRegistry())
		m := f.b.metrics
		req := &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "worker"}
		f.publish("one")
		f.bind("mail", normal)
		f.pull("mail", normal)
		checkMetric(t, m.pullWaits, 0)
		checkMetric(t, m.pullResponses.WithLabelValues("delivered"), 1)

		ctx, cancel := context.WithTimeout(f.ctx, 350*time.Millisecond)
		defer cancel()
		if _, err := f.b.Pull(ctx, "mail-worker", req); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("canceled Pull: %v", err)
		}
		checkMetric(t, m.pullWaits, 2)
		checkMetric(t, m.pullWaitSeconds, .35)
		checkMetric(t, m.pullResponses.WithLabelValues("empty"), 0)

		empty, err := f.b.Pull(f.ctx, "mail-worker", req)
		if err != nil || empty == nil || empty.Delivery != nil {
			t.Fatalf("empty Pull: %v, %v", empty, err)
		}
		checkMetric(t, m.pullResponses.WithLabelValues("empty"), 1)
		checkMetric(t, m.pullWaitSeconds, 15.35)
	})
}

func TestMetricsRunWorkerAndSampler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		reg := prometheus.NewPedanticRegistry()
		f.b.EnableMetrics(reg)
		m := f.b.metrics
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		go f.b.Run(ctx)
		synctest.Wait()
		// The fake Receive fails immediately on an empty log. Every worker
		// enters backoff, while the independent sampler visits a single scope.
		checkMetric(t, m.workerRetries.WithLabelValues("mail", "redrive", "1"), 1)
		checkMetric(t, m.queueSample.WithLabelValues("mail", "normal", "0"), float64(f.db.now)/1000)
		checkMetric(t, m.queueSample.WithLabelValues("mail", "normal", "1"), 0)
		cancel()
		synctest.Wait()

		// Gathering registered collectors must work with the Store offline.
		f.b.store = nil
		if _, err := reg.Gather(); err != nil {
			t.Fatal(err)
		}
	})
}
