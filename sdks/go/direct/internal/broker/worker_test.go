package broker

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

type workerSender func() int

func (send workerSender) Send(context.Context, []byte) (int, error) { return send(), nil }

func pushWorker(t *testing.T, send workerSender) (*fixture, storage.Scope) {
	t.Helper()
	f := newFixture(t)
	f.db.rows = make(map[string]storage.Record)
	sub := &f.topics[0].Subscriptions[0]
	sub.PullClientURI, sub.Push = "", send
	f.restart()
	return f, f.b.routes["mail"].lane(normal, 1)
}

func TestPushWorkerReadsAndRetryDeadlines(t *testing.T) {
	for _, tc := range []struct {
		name   string
		times  []time.Duration
		state  pb.State
		checks int // additional cursor reads while waiting, at most two seconds apart
	}{
		{"success", []time.Duration{0}, acknowledged, 0},
		{"retry", []time.Duration{0, time.Second}, acknowledged, 1},
		{"dead", []time.Duration{0, time.Second, 3 * time.Second, 7 * time.Second, 15 * time.Second}, held, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var times []time.Duration
				var reads *afterRead
				f, s := pushWorker(t, func() int {
					times = append(times, time.Since(start))
					// Simulate storage latency between deciding and committing.
					// A fixed polling interval would miss the retry deadline.
					reads.run = func() { time.Sleep(137 * time.Millisecond) }
					if tc.state == acknowledged && len(times) == len(tc.times) {
						return 204
					}
					return 503
				})
				f.b.now = func() int64 { return f.db.now + time.Since(start).Milliseconds() }
				p := f.publish("one")
				reads = &afterRead{Store: f.db, key: laneKey(s)}
				f.b.store = reads
				f.db.loseAckReply = true // reconcile native cleanup via Inspect
				ctx, cancel := context.WithTimeout(f.ctx, 20*time.Second)
				defer cancel()
				if err := f.b.process(ctx, s, "native"); err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(times, tc.times) || f.db.next[s] != 1 {
					t.Fatalf("dispatch times %v, native next %d", times, f.db.next[s])
				}
				var cursors int
				for _, key := range reads.keys {
					if key == laneKey(s) {
						cursors++
					}
				}
				// One bind, one reserve and one settle per attempt, plus waits.
				if want := 1 + 2*len(times) + tc.checks; cursors != want {
					t.Fatalf("cursor reads = %d, want %d", cursors, want)
				}
				rows := f.history(p.PublicationId)
				if len(rows) != 2*len(times) || rows[len(rows)-1].Outcome != tc.state {
					t.Fatalf("unexpected history: %v", rows)
				}
			})
		})
	}
}

func TestPushWorkerRequiresConfirmedSettlement(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func(*memoryStore)
		want error
	}{
		{"uncommitted", func(db *memoryStore) { db.fail = storage.ErrFull }, storage.ErrFull},
		{"lost reply", func(db *memoryStore) { db.loseReply = true }, storage.ErrUnknown},
		{"late response", func(db *memoryStore) { db.now += lease }, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var db *memoryStore
				calls := 0
				f, s := pushWorker(t, func() int {
					calls++
					tc.fail(db)
					return 204
				})
				db = f.db
				f.publish("one")
				ctx, cancel := context.WithTimeout(f.ctx, 750*time.Millisecond)
				defer cancel()
				err := f.b.process(ctx, s, "native")
				if !errors.Is(err, tc.want) || db.next[s] != 0 || calls != 1 {
					t.Fatalf("err=%v native next=%d dispatches=%d", err, db.next[s], calls)
				}
				if tc.want == storage.ErrUnknown {
					f.cleanup(normal)
					if db.next[s] != 1 || calls != 1 {
						t.Fatal("lost settlement reply did not recover as cleanup only")
					}
				}
			})
		})
	}
}

func TestPushWorkerRechecksActiveHeadAfterRemoteSettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, s := pushWorker(t, func() int {
			t.Fatal("reissued another worker's reservation")
			return 0
		})
		f.publish("one")
		frame := f.bind("mail", normal)
		remote := f.b
		r := remote.routes["mail"]
		claim, _, err := remote.reserve(f.ctx, r, normal, 1, "old", &frame)
		if err != nil || claim == nil {
			t.Fatalf("reserve: %v, %v", claim, err)
		}
		f.restart() // the old worker's wake signal won't reach this replica
		start := time.Now()
		go func() {
			time.Sleep(100 * time.Millisecond)
			if _, err := remote.settle(f.ctx, r, outcome{receipt: claim.receipt, nonce: claim.nonce, status: 204}); err != nil {
				t.Error(err)
			}
		}()
		f.cleanup(normal)
		if time.Since(start) != 500*time.Millisecond || f.db.next[s] != 1 {
			t.Fatalf("cleanup after %v, native next %d", time.Since(start), f.db.next[s])
		}
	})
}
