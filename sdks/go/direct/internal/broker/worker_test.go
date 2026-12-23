package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/camp/workerpool"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

type workerSender func() int

func (send workerSender) Send(context.Context, []byte, *uint64) (int, uint64, error) {
	return send(), 0, nil
}

type contextWorkerSender func(context.Context) (int, error)

func (send contextWorkerSender) Send(ctx context.Context, _ []byte, _ *uint64) (int, uint64, error) {
	status, err := send(ctx)
	return status, 0, err
}

type fencedAckStore struct{ storage.Store }

func (s fencedAckStore) Ack(context.Context, storage.Scope, string, []byte) error {
	return storage.ErrAssignmentChanged
}

type cursorConflictStore struct {
	*afterRead
	conflicted bool
}

func (s *cursorConflictStore) Get(ctx context.Context, key string) (storage.Record, error) {
	if key == s.key && !s.conflicted {
		s.conflicted = true
		s.keys = append(s.keys, key)
		return storage.Record{}, storage.ErrConflict
	}
	return s.afterRead.Get(ctx, key)
}

func TestPushCursorConflictDiscardsObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, scope := pushWorker(t, func() int {
			t.Fatal("resending an active attempt")
			return 0
		})
		id := f.publish("conflict").PublicationId
		frame := f.bind("mail", normal)
		if claim, _, err := f.b.reserve(f.ctx, f.b.routes["mail"], normal, 1, "remote", &frame); err != nil || claim == nil {
			t.Fatal("remote reservation", err)
		}
		reads := &cursorConflictStore{afterRead: &afterRead{Store: f.db, key: rowKey(id, "mail")}}
		f.b.store = reads
		a := &assignment{b: f.b, scope: scope, owner: "native", permits: NewPushPermits(2)}
		done, delay, err := a.advance(f.ctx, &transportHead{frame: frame})
		if err != nil || done || delay != 500*time.Millisecond || len(reads.keys) != 5 || reads.keys[4] != laneKey(scope) {
			t.Fatalf("conflicted observation reused: done=%t delay=%v reads=%v err=%v", done, delay, reads.keys, err)
		}
	})
}

func TestPushPermitFailureRecovery(t *testing.T) {
	for _, mode := range []string{"success", "timeout", "cancel", "conflict", "unknown", "reservation-unknown", "reassignment"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, scope := pushWorker(t, func() int {
					t.Fatal("blind resend after restart")
					return 0
				})
				f.publish("once")
				frame := f.bind("mail", normal)
				ctx, cancel := context.WithCancel(f.ctx)
				defer cancel()
				calls := 0
				route := f.b.routes["mail"]
				route.pushTimeout = 10 * time.Millisecond
				route.push = contextWorkerSender(func(ctx context.Context) (int, error) {
					calls++
					switch mode {
					case "timeout":
						<-ctx.Done()
						return 0, ctx.Err()
					case "cancel":
						cancel()
					case "conflict":
						f.db.fail = storage.ErrConflict
					case "unknown":
						f.db.loseReply = true
					}
					return 204, nil
				})
				f.b.routes["mail"] = route
				if mode == "reservation-unknown" {
					f.db.loseReply = true
				}
				if mode == "reassignment" {
					f.b.store = fencedAckStore{f.db}
				}
				permits := NewPushPermits(2)
				a := &assignment{b: f.b, scope: scope, owner: "native", permits: permits}
				_, _, err := a.advance(ctx, &transportHead{frame: frame})
				switch mode {
				case "cancel":
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				case "unknown":
					if !errors.Is(err, storage.ErrUnknown) {
						t.Fatal(err)
					}
				case "reassignment":
					if !errors.Is(err, storage.ErrAssignmentChanged) {
						t.Fatal(err)
					}
				default:
					if err != nil {
						t.Fatal(err)
					}
				}
				if calls != 1 || permits.used != 0 {
					t.Fatal("dispatch repeated or permit leaked", calls, permits.used)
				}
				// Reopen without any Step-local observations. The live lease,
				// retry due time or settled prefix must prevent another send.
				f.restart()
				if mode == "cancel" || mode == "timeout" || mode == "unknown" || mode == "reassignment" {
					next := &assignment{b: f.b, scope: scope, owner: "native-new", permits: permits}
					_, _, err := next.advance(f.ctx, &transportHead{frame: frame})
					if err != nil || permits.used != 0 || calls != 1 {
						t.Fatal("unsafe recovery", calls, permits.used, err)
					}
				}
			})
		})
	}
}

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
				if err := f.process(ctx, s, "native"); err != nil {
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
				err := f.process(ctx, s, "native")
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
			if _, err := remote.settle(f.ctx, r, outcome{receipt: claim.receipt, nonce: claim.nonce, status: 204, pushLease: claim.pushLease}); err != nil {
				t.Error(err)
			}
		}()
		f.cleanup(normal)
		if time.Since(start) != 500*time.Millisecond || f.db.next[s] != 1 {
			t.Fatalf("cleanup after %v, native next %d", time.Since(start), f.db.next[s])
		}
	})
}

func TestPushSharedWorkerProgress(t *testing.T) {
	for _, workers := range []int{1, 2, 8} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				limits := workerpool.DefaultLimits()
				limits.Workers, limits.Queue = workers, 1
				// Two synthetic notification Receivers, all blocked Pushes,
				// and both provisional Flashlight TTL/index declarations.
				limits.Bytes = int64(16+2*max(1, workers-1)+17+20) << 20
				pool, err := workerpool.New(limits)
				if err != nil {
					t.Fatal(err)
				}
				release := make(chan struct{})
				var started, peer atomic.Int32
				permits := NewPushPermits(workers)
				for i := range 2 {
					if err := pool.Register(workerpool.Task{ID: fmt.Sprint("receiver", i), Cost: workerpool.Cost{Receivers: 1, Bytes: 8 << 20}, Step: func(context.Context) workerpool.Result {
						<-pool.Quiescing()
						return workerpool.Result{}
					}}); err != nil {
						t.Fatal(err)
					}
				}
				for i := 0; i <= workers; i++ {
					f, scope := pushWorker(t, func() int {
						started.Add(1)
						<-release
						return 204
					})
					f.b.namespace = fmt.Sprintf("n%d", i)
					f.publish("blocked")
					frame := f.bind("mail", normal)
					if err := f.b.Register(pool, pool.Register, permits, false); err != nil {
						t.Fatal(err)
					}
					for _, a := range f.b.assignments {
						if a.scope == scope {
							a.head.Store(&transportHead{frame: frame})
						}
					}
				}
				if err := pool.Register(workerpool.Task{ID: "peer", Cost: workerpool.Cost{Workers: 1}, Step: func(context.Context) workerpool.Result {
					peer.Add(1)
					return workerpool.Result{}
				}}); err != nil {
					t.Fatal(err)
				}
				var demand atomic.Bool
				var ttl, index atomic.Int32
				for _, job := range []struct {
					id      string
					bytes   int64
					ran     *atomic.Int32
					control int
				}{{"ttl-peer", 17 << 20, &ttl, 0}, {"index-peer", 20 << 20, &index, 1}} {
					if err := pool.Register(workerpool.Task{ID: job.id, Cost: workerpool.Cost{Workers: 1, Controls: job.control, Bytes: job.bytes}, Step: func(context.Context) workerpool.Result {
						if demand.Load() {
							job.ran.Add(1)
						}
						return workerpool.Result{}
					}}); err != nil {
						t.Fatal(err)
					}
				}
				binding := newFixture(t)
				binding.publish("bind-peer")
				bindScope := binding.b.routes["mail"].lane(normal, 1)
				bindFrame, err := binding.db.Receive(binding.ctx, bindScope, "peer", nil)
				if err != nil {
					t.Fatal(err)
				}
				bindPeer := &assignment{b: binding.b, scope: bindScope, pending: &storage.Delivery{Frame: &bindFrame, Park: func() func() { return func() {} }}}
				ack := newFixture(t)
				ack.publish("ack-peer")
				ackFrame := ack.bind("mail", normal)
				ack.ack(ack.pull("mail", normal).Receipt)
				ackScope := ack.b.routes["mail"].lane(normal, 1)
				ackPeer := &assignment{b: ack.b, scope: ackScope, owner: "peer"}
				ackPeer.head.Store(&transportHead{frame: ackFrame})
				retrying, _ := pushWorker(t, func() int { return 503 })
				retryID := retrying.publish("retry-peer").PublicationId
				retryFrame := retrying.bind("mail", normal)
				retryRoute := retrying.b.routes["mail"]
				claim, _, err := retrying.b.reserve(retrying.ctx, retryRoute, normal, 1, "peer", &retryFrame)
				if err != nil || claim == nil {
					t.Fatal("retry setup", err)
				}
				if _, err := retrying.b.send(retrying.ctx, retryRoute, claim); err != nil {
					t.Fatal(err)
				}
				retrying.db.now += 1000
				retryKey := dueKey("retry", retrying.db.now, ref(retryID, "mail"))
				for id, step := range map[string]func(context.Context) workerpool.Result{
					"bind-peer": bindPeer.bindPending,
					"ack-peer":  ackPeer.progress,
					"retry-peer": func(ctx context.Context) workerpool.Result {
						retrying.b.sweepPrefix(ctx, "retry")
						return workerpool.Result{}
					},
				} {
					if err := pool.Register(workerpool.Task{ID: id, Cost: workerpool.Cost{Workers: 1, Bytes: 2 << 20}, Step: func(ctx context.Context) workerpool.Result {
						if !demand.Load() {
							return workerpool.Result{}
						}
						return step(ctx)
					}}); err != nil {
						t.Fatal(err)
					}
				}
				done := make(chan error, 1)
				go func() { done <- pool.Run(t.Context()) }()
				synctest.Wait()
				before := peer.Load()
				demand.Store(true)
				for _, id := range []string{"ttl-peer", "index-peer", "bind-peer", "ack-peer", "retry-peer"} {
					if err := pool.Wake(id); err != nil {
						t.Fatal(err)
					}
				}
				if err := pool.Wake("peer"); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				wantPeer := before
				if workers > 1 {
					wantPeer++
				}
				if got := started.Load(); got != int32(max(1, workers-1)) || peer.Load() != wantPeer {
					t.Errorf("blocked sends=%d want=%d; peer before=%d after=%d", got, max(1, workers-1), before, peer.Load())
				}
				if workers > 1 && (ttl.Load() != 1 || index.Load() != 1) {
					t.Errorf("peer TTL=%d index=%d before release", ttl.Load(), index.Load())
				}
				if workers > 1 {
					row, err := retrying.db.Get(retrying.ctx, retryKey)
					if err != nil || row.Value != nil || bindPeer.head.Load() == nil || ack.db.next[ackScope] != 1 {
						t.Error("bind, settled ACK or due retry stalled behind Push permits", err)
					}
				}
				close(release)
				synctest.Wait()
				pool.Quiesce()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if got := started.Load(); got != int32(workers+1) {
					t.Errorf("waiting Push did not resume: %d", got)
				}
				if permits.used != 0 || pool.Stats().Used != (workerpool.Cost{}) {
					t.Fatal("leaked permits or Camp reservations")
				}
			})
		})
	}
}

func TestPushRemoteReadBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, scope := pushWorker(t, func() int {
			t.Fatal("blind resend")
			return 0
		})
		f.publish("remote")
		frame := f.bind("mail", normal)
		remote, route := f.b, f.b.routes["mail"]
		claim, _, err := remote.reserve(f.ctx, route, normal, 1, "remote", &frame)
		if err != nil || claim == nil {
			t.Fatal("remote reservation", err)
		}
		f.restart()
		reads := &afterRead{Store: f.db}
		f.b.store = reads
		a := &assignment{b: f.b, scope: scope, owner: "native", permits: NewPushPermits(2)}
		head := &transportHead{frame: frame}
		for i := 0; i < 3; i++ {
			reads.keys = nil
			done, delay, err := a.advance(f.ctx, head)
			if err != nil || done || delay != 500*time.Millisecond || len(reads.keys) != 2 {
				t.Fatalf("unchanged check: done=%t delay=%v reads=%v err=%v", done, delay, reads.keys, err)
			}
			time.Sleep(delay)
		}
		if _, err := remote.settle(f.ctx, route, outcome{receipt: claim.receipt, nonce: claim.nonce, status: 204, pushLease: claim.pushLease}); err != nil {
			t.Fatal(err)
		}
		reads.keys = nil
		done, _, err := a.advance(f.ctx, head)
		if err != nil || !done || len(reads.keys) != 1 || f.db.next[scope] != 1 {
			t.Fatalf("remote completion: done=%t reads=%v next=%d err=%v", done, reads.keys, f.db.next[scope], err)
		}
	})
}

func TestPushPermitRefusalChecksSettlement(t *testing.T) {
	f, scope := pushWorker(t, func() int {
		t.Fatal("dispatch without a permit")
		return 0
	})
	id := f.publish("refused").PublicationId
	frame := f.bind("mail", normal)
	p := NewPushPermits(2)
	holder := &assignment{}
	if !p.try(holder) {
		t.Fatal("first permit refused")
	}
	defer p.release()
	a := &assignment{b: f.b, scope: scope, owner: "native", permits: p}
	head := &transportHead{frame: frame}
	done, delay, err := a.advance(f.ctx, head)
	if err != nil || done || delay != 500*time.Millisecond || len(f.history(id)) != 0 {
		t.Fatalf("refusal changed delivery: done=%t delay=%v err=%v", done, delay, err)
	}
	r := f.b.routes["mail"]
	claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "remote", &frame)
	if err != nil || claim == nil {
		t.Fatal("remote reservation", err)
	}
	if _, err := f.b.settle(f.ctx, r, outcome{receipt: claim.receipt, nonce: claim.nonce, status: 204, pushLease: claim.pushLease}); err != nil {
		t.Fatal(err)
	}
	done, _, err = a.advance(f.ctx, head)
	if err != nil || !done || f.db.next[scope] != 1 {
		t.Fatal("refusal prevented settled-prefix ACK", done, err)
	}
	a.unpark()
}

// Execute exactly one frame with a fixed Consumer for storage fault tests.
func (fixture *fixture) process(ctx context.Context, s storage.Scope, owner string) error {
	b := fixture.b
	f, err := fixture.db.Receive(ctx, s, owner, nil)
	if err != nil {
		return err
	}
	settled, err := b.bind(ctx, s, f)
	if err != nil {
		return err
	}
	permits := NewPushPermits(2)
	a := assignment{b: b, scope: s, owner: owner, permits: permits}
	defer func() {
		if permits.used != 0 {
			fixture.t.Error("Push permit leaked")
		}
	}()
	h := &transportHead{frame: f, settled: settled}
	for {
		done, d, err := a.advance(ctx, h)
		if done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
		}
	}
}

func (b *Broker) runTask(ctx context.Context, id string, step func(context.Context) workerpool.Result) {
	p, _ := workerpool.New(workerpool.DefaultLimits())
	b.pool.Store(p)
	if err := p.Register(workerpool.Task{ID: id, Step: step}); err != nil {
		panic(err)
	}
	if err := p.Run(ctx); err != nil {
		panic(err)
	}
}
func (b *Broker) runMaintenance(ctx context.Context) {
	b.runTask(ctx, b.id("maintenance"), b.maintenanceStep())
}
func (b *Broker) runTicks(ctx context.Context, grant access) {
	b.runTask(ctx, b.id("tick/"+grant.publisher), b.tickStep(grant, nil))
}
func (b *Broker) Run(ctx context.Context) {
	p, _ := workerpool.New(workerpool.DefaultLimits())
	if err := b.Register(p, p.Register, NewPushPermits(workerpool.DefaultLimits().Workers), true); err != nil {
		panic(err)
	}
	if err := p.Run(ctx); err != nil {
		panic(err)
	}
}
