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
