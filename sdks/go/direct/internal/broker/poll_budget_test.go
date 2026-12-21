package broker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Delay the first lane read, including stores that return data after timeout.
type pollStore struct {
	storage.Store
	readDelay    time.Duration
	ignoreCancel bool
	apply        func(context.Context, storage.Change) error
}

func (s *pollStore) Get(ctx context.Context, key string) (storage.Record, error) {
	if s.readDelay > 0 {
		delay := s.readDelay
		s.readDelay = 0
		if s.ignoreCancel {
			time.Sleep(delay)
		} else {
			select {
			case <-ctx.Done():
				return storage.Record{}, ctx.Err()
			case <-time.After(delay):
			}
		}
	}
	return s.Store.Get(ctx, key)
}
func (s *pollStore) Apply(ctx context.Context, c storage.Change) error {
	if s.apply != nil {
		return s.apply(ctx, c)
	}
	return s.Store.Apply(ctx, c)
}

func TestPullReservationBudget(t *testing.T) {
	for _, tc := range []struct {
		name                                        string
		delay                                       time.Duration
		ignoreCancel, conflict, loseReply, delivery bool
	}{
		{"before", 15*time.Second - time.Millisecond, false, false, false, true},
		{"at deadline", 15 * time.Second, true, false, false, false},
		{"slow read", 16 * time.Second, false, false, false, false},
		{"conflict backoff", 15*time.Second - time.Millisecond, false, true, false, false},
		{"late committed reply", 15*time.Second - time.Millisecond, false, false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t)
				id := f.publish("poll").PublicationId
				f.bind("mail", normal)
				start := time.Now()
				f.b.now = func() int64 { return f.db.now + time.Since(start).Milliseconds() }
				ctx, cancel := context.WithTimeout(f.ctx, 22*time.Second)
				defer cancel()
				calls := 0
				store := &pollStore{Store: f.db, readDelay: tc.delay, ignoreCancel: tc.ignoreCancel}
				store.apply = func(ctx context.Context, c storage.Change) error {
					calls++
					if time.Since(start) >= 15*time.Second {
						t.Fatal("new Apply started after poll budget")
					}
					if tc.conflict {
						return storage.ErrConflict
					}
					if tc.loseReply {
						f.db.loseReply = true
						err := f.db.Apply(ctx, c)
						time.Sleep(50 * time.Millisecond)
						if ctx.Err() != nil {
							t.Fatal("in-flight Apply lost the caller context")
						}
						return err
					}
					return f.db.Apply(ctx, c)
				}
				f.b.store = store
				r, err := f.b.Pull(ctx, "mail-worker", &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "poll"})
				if err != nil || r == nil || (r.Delivery != nil) != tc.delivery {
					t.Fatalf("%v after %v: %v", r, time.Since(start), err)
				}
				if (tc.delivery || tc.conflict) != (calls == 1) || calls > 1 {
					t.Fatalf("Apply calls %d", calls)
				}
				if !tc.delivery && (time.Since(start) != 15*time.Second || len(f.history(id)) != 0 || f.flow().InFlight != 0) {
					t.Fatalf("late reservation or extended wait %v", time.Since(start))
				}
				if tc.delivery {
					f.b.store = f.db
					f.ack(r.Receipt)
				}
			})
		})
	}
}

func TestPullEarlierCallerDeadlineDuringRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.b.store = &pollStore{Store: f.db, readDelay: 20 * time.Second}
		ctx, cancel := context.WithTimeout(f.ctx, time.Second)
		defer cancel()
		_, err := f.b.Pull(ctx, "mail-worker", &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "cancel"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
}
