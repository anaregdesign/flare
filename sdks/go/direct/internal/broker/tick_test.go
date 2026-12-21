package broker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"
)

func TestTickPublisherScope(t *testing.T) {
	f := newFixture(t)
	if f.b.auth("publisher").publishers["jobs"].tickInterval != 0 {
		t.Fatal("unexpected periodic publisher")
	}
	f.publish(tickPrefix + "ordinary") // No reserved IDs when disabled.
	f.topics[0].TickInterval = time.Millisecond
	if _, err := New(f.ctx, f.db, "flint", f.topics); err == nil {
		t.Fatal("invalid internal interval was accepted")
	}
	f.topics[0].TickInterval = time.Minute
	f.restart()
	grant := f.b.auth("publisher").publishers["jobs"]
	m := grant.tickMessage(1699999980000)
	req := &pb.PublishRequest{Message: m}
	for caller, want := range map[string]error{"publisher": ErrInvalid, "mail-worker": ErrDenied} {
		if _, err := f.b.Publish(f.ctx, caller, req); !errors.Is(err, want) {
			t.Fatalf("external tick: %v, want %v", err, want)
		}
	}
	m.Topic = "retry-mail"
	if _, err := f.b.publish(f.ctx, grant, m); !errors.Is(err, ErrDenied) {
		t.Fatal("publisher escaped its source Topic")
	}
	f.publish("ordinary")
}

func TestTickReplicasAndRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.topics[0].TickInterval = time.Minute
		epoch := time.Now()
		// Lose the first reply. The second replica and a same-slot restart
		// must see the original decision and must not enqueue another frame.
		start := func() context.CancelFunc {
			f.restart()
			f.b.now = func() int64 { return 1700000039999 + time.Since(epoch).Milliseconds() }
			ctx, cancel := context.WithCancel(f.ctx)
			go f.b.runTicks(ctx, f.b.auth("publisher").publishers["jobs"])
			synctest.Wait()
			return cancel
		}
		f.db.loseReply = true
		first := start()
		second := start()
		defer second()
		first()
		synctest.Wait()
		third := start()
		defer third()
		if len(f.db.logs["jobs"]) != 1 {
			t.Fatal("expected one publication for three observations")
		}
		f.bind("mail", normal)
		d := f.pull("mail", normal)
		want := &pb.Message{Topic: "jobs", Id: "whistle.tick.v1/60/1699999980",
			Type: "whistle.tick.v1", Source: "whistle", ContentType: "application/json",
			Data: []byte(`{"interval_seconds":60,"slot_start_ms":1699999980000}`)}
		if !proto.Equal(d.Delivery.Message, want) {
			t.Fatalf("unexpected tick: %v", d.Delivery.Message)
		}
		f.ack(d.Receipt)
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if len(f.db.logs["jobs"]) != 2 {
			t.Fatal("expected one new publication at the exact UTC boundary")
		}
	})
}

func TestTickSkipsMissedSlotsAndRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.topics[0].TickInterval = time.Second
		f.restart()
		var clock atomic.Int64
		clock.Store(f.db.now)
		f.b.now = clock.Load
		f.b.EnableMetrics(prometheus.NewRegistry())
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		f.db.fail = storage.ErrFull
		go f.b.runTicks(ctx, f.b.auth("publisher").publishers["jobs"])
		synctest.Wait()
		checkMetric(t, f.b.metrics.tickFailures.WithLabelValues("jobs"), 1)
		if len(f.db.logs) != 0 {
			t.Fatal("retried the failed slot")
		}
		clock.Add(3600000)
		time.Sleep(time.Second)
		synctest.Wait()
		if len(f.db.logs["jobs"]) != 1 {
			t.Fatal("unexpected backfill after clock jump")
		}
		f.bind("mail", normal)
		if got := f.pull("mail", normal).Delivery.Message.Id; got != "whistle.tick.v1/1/1700003600" {
			t.Fatalf("expected current slot, got %s", got)
		}
		clock.Add(-2000)
		time.Sleep(time.Second)
		synctest.Wait()
		cancel()
		synctest.Wait()
		clock.Add(5000)
		time.Sleep(time.Second)
		synctest.Wait()
		if len(f.db.logs["jobs"]) != 1 {
			t.Fatal("published after clock rollback or shutdown")
		}
	})
}
