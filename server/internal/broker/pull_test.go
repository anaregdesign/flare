package broker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/anaregdesign/flare/pb/flare/v1"
	"github.com/anaregdesign/flare/server/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
)

// Interleave a second operation just after a particular read. Used only by
// single-threaded tests. Nested reads must bypass the hook.
type afterRead struct {
	storage.Store
	key string
	run func()
}

func (s *afterRead) Get(ctx context.Context, key string) (storage.Record, error) {
	row, err := s.Store.Get(ctx, key)
	if key == s.key && s.run != nil {
		run := s.run
		s.run = nil
		run()
	}
	return row, err
}

func TestPullBindDuringCursorRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		p := f.publish("one")
		scope := f.b.routes["mail"].lane(normal, 1)
		f.b.store = &afterRead{f.db, laneKey(scope), func() { f.bind("mail", normal) }}
		start := time.Now()
		if got := f.pull("mail", normal); got.Delivery.PublicationId != p.PublicationId || time.Since(start) != 0 {
			t.Fatal("lost notification between cursor read and wait")
		}
	})
}

func TestPullWakesOneWaiterInBoundScope(t *testing.T) {
	for _, lane := range []pb.Lane{normal, redrive} {
		t.Run(lane.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t)
				p := f.publish("one")
				if lane == redrive {
					if _, err := f.b.Redrive(f.ctx, "mail-operator", redriveRequest(f.deadLetter(normal))); err != nil {
						t.Fatal(err)
					}
				}
				f.b.EnableMetrics(prometheus.NewRegistry())
				ctx, cancel := context.WithCancel(f.ctx)
				defer cancel()
				const callers = 5
				results := make(chan *pb.PullResponse, callers)
				for i := range callers {
					partition := uint32(1)
					if i == 0 {
						partition = 0
					}
					go func() {
						got, err := f.b.Pull(ctx, "mail-worker", &pb.PullRequest{Subscription: "mail", Lane: lane, Partition: partition, Consumer: "worker"})
						if err == nil {
							results <- got
						} else if !errors.Is(err, context.Canceled) {
							t.Error(err)
						}
					}()
				}
				synctest.Wait()
				scope := f.b.routes["mail"].lane(lane, 1)
				f.b.signal(scope)
				synctest.Wait()
				if len(f.b.wake[scope]) != 1 || len(results) != 0 {
					t.Fatal("Pull consumed a transport worker signal")
				}
				checkMetric(t, f.b.metrics.pullWaits, 0)
				f.bind("mail", lane)
				synctest.Wait()
				checkMetric(t, f.b.metrics.pullWaits, 1)
				cancel()
				synctest.Wait()
				if len(results) != 1 {
					t.Fatalf("got %d deliveries before fallback, want one", len(results))
				}
				if d := (<-results).GetDelivery(); d.GetPublicationId() != p.PublicationId || d.Lane != lane || d.Partition != 1 {
					t.Fatal("wrong head")
				}
			})
		})
	}
}

func TestPullFallbackAfterUnobservedBind(t *testing.T) {
	for _, remote := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			f := newFixture(t)
			f.publish("one")
			poller := f.b
			if remote {
				f.restart() // separate replica sharing the Store
			}
			req := &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "worker"}
			start := time.Now()
			done := make(chan struct{})
			defer func() { <-done }()
			go func() {
				defer close(done)
				got, err := poller.Pull(f.ctx, "mail-worker", req)
				if err != nil || got.GetDelivery() == nil || time.Since(start) != 200*time.Millisecond {
					t.Errorf("fallback after %v, delivery=%t, err=%v", time.Since(start), got.GetDelivery() != nil, err)
				}
			}()
			synctest.Wait()
			if remote {
				f.bind("mail", normal)
				return
			}
			scope := f.b.routes["mail"].lane(normal, 1)
			f.db.loseReply = true
			if _, err := f.b.bind(f.ctx, scope, f.db.logs["jobs"][0]); !errors.Is(err, storage.ErrUnknown) {
				t.Fatalf("bind error = %v", err)
			}
		})
	}
}

func (f *fixture) failPull(p *pb.PullResponse) int64 {
	f.t.Helper()
	n, err := f.b.Nack(f.ctx, "mail-worker", &pb.NackRequest{Receipt: p.Receipt, ReasonCode: pb.Reason_REASON_RETRY_REQUESTED})
	if err != nil || n.GetDisposition() != waiting {
		f.t.Fatalf("Nack = %v, %v", n, err)
	}
	return n.RetryAt
}

func TestPullWaitsForRetryDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.b.EnableMetrics(prometheus.NewRegistry())
		start := time.Now()
		f.b.now = func() int64 { return f.db.now + time.Since(start).Milliseconds() }
		f.publish("one")
		f.bind("mail", normal)
		p := f.pull("mail", normal)
		req := &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "worker"}
		for _, waits := range []float64{1, 2, 4, 8} {
			due := f.failPull(p)
			var err error
			p, err = f.b.Pull(f.ctx, "mail-worker", req)
			if err != nil || p.GetDelivery() == nil || f.b.now() != due {
				t.Fatalf("reservation at %d, want %d, err=%v", f.b.now(), due, err)
			}
			// Cumulative pauses for the 1, 2, 4 and 8 second delays,
			// with one recheck every two seconds during longer waits.
			checkMetric(t, f.b.metrics.pullWaits, waits)
		}
		checkMetric(t, f.b.metrics.pullWaitSeconds, 15)
	})
}

func TestPullRetryHintCannotAuthorizeDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		p := f.publish("one")
		f.bind("mail", normal)
		for range 3 {
			f.db.now = f.failPull(f.pull("mail", normal))
		}
		due := f.failPull(f.pull("mail", normal))
		f.db.now -= 30000 // a clock rollback leaves the durable floor in force
		req := &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "worker"}
		start := time.Now()
		ctx, cancel := context.WithTimeout(f.ctx, 750*time.Millisecond)
		defer cancel()
		go func() {
			time.Sleep(100 * time.Millisecond)
			f.b.pullReady[f.b.routes["mail"].lane(normal, 1)] <- struct{}{}
		}()
		if _, err := f.b.Pull(ctx, "mail-worker", req); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 750*time.Millisecond {
			t.Fatalf("cancellation after %v: %v", time.Since(start), err)
		}
		start = time.Now()
		got, err := f.b.Pull(f.ctx, "mail-worker", req)
		if err != nil || got == nil || got.Delivery != nil || time.Since(start) != 15*time.Second || len(f.history(p.PublicationId)) != 8 {
			t.Fatalf("unexpected reservation or poll budget at %v, err=%v", time.Since(start), err)
		}
		f.db.now = due
		if d := f.pull("mail", normal).Delivery; d.Attempt != 5 {
			t.Fatalf("attempt %d after clock recovery", d.Attempt)
		}
	})
}

func TestPullRechecksAfterRemoteSettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.publish("one")
		next := f.publish("two")
		f.bind("mail", normal)
		for range 2 {
			f.db.now = f.failPull(f.pull("mail", normal))
		}
		due := f.failPull(f.pull("mail", normal))
		poller := f.b
		f.restart()
		start := time.Now()
		done := make(chan struct{})
		go func() {
			defer close(done)
			req := &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "worker"}
			got, err := poller.Pull(f.ctx, "mail-worker", req)
			if err != nil || got.GetDelivery().GetPublicationId() != next.PublicationId || time.Since(start) != 2*time.Second {
				t.Errorf("stale head or wrong recheck delay %v, err=%v", time.Since(start), err)
			}
		}()
		synctest.Wait()
		f.db.now = due
		f.ack(f.pull("mail", normal).Receipt)
		f.cleanup(normal)
		f.bind("mail", normal)
		<-done
	})
}
