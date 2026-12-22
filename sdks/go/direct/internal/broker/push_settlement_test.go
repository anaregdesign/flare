package broker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

func TestPushKeepsHTTPOutcomeAcrossFlowConflicts(t *testing.T) {
	for _, status := range []int{204, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				calls := 0
				f, s := pushWorker(t, func() int {
					calls++
					if calls == 1 {
						return status
					}
					return 204
				})
				p := f.publish("contention")
				remote := f.b
				f.restart()
				f.b.now = func() int64 { return f.db.now + time.Since(start).Milliseconds() }
				conflicts := 0
				// Operator writes change the same row as concurrent reservations
				// in other partitions. Exhaust a full batch of guarded retries.
				f.b.store = &pollStore{Store: f.db, apply: func(ctx context.Context, c storage.Change) error {
					if calls > 0 && conflicts < 8 {
						q := pauseRequest(fmt.Sprint(conflicts), uint64(conflicts), false)
						if _, err := remote.SetPaused(ctx, "mail-operator", q); err != nil {
							t.Fatal(err)
						}
						conflicts++
					}
					return f.db.Apply(ctx, c)
				}}
				if err := f.process(f.ctx, s, "native"); err != nil {
					t.Fatal(err)
				}
				rows := f.history(p.PublicationId)
				want := 1
				if status == 503 {
					want = 2
					if len(rows) != 4 || rows[1].Outcome != waiting || rows[2].ReservedAt < rows[1].RetryAt || rows[2].DeliveryId == rows[1].DeliveryId {
						t.Fatalf("wrong retry: %v", rows)
					}
				}
				if conflicts != 8 || calls != want || f.db.next[s] != 1 || f.flow().InFlight != 0 || len(rows) != 2*want || rows[1].HttpStatus != uint32(status) || rows[0].DeliveryId != rows[1].DeliveryId || rows[len(rows)-1].Outcome != acknowledged {
					t.Fatalf("conflicts=%d dispatches=%d next=%d history=%v", conflicts, calls, f.db.next[s], rows)
				}
			})
		})
	}
}

func TestPushSettlementCutoffs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		want      error
		committed bool
	}{
		{"lease during backoff", ErrStale, false},
		{"rollback after reservation", ErrStale, false},
		{"cancel after conflict", context.Canceled, false},
		{"unknown", storage.ErrUnknown, false},
		{"ambiguous conflict", storage.ErrUnknown, false},
		{"lost reply", storage.ErrUnknown, true},
		{"full", storage.ErrFull, false},
		{"storage timeout", context.DeadlineExceeded, false},
		{"late commit", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				f, _ := pushWorker(t, func() int { calls++; return 204 })
				p := f.publish("cutoff")
				frame := f.bind("mail", normal)
				r := f.b.routes["mail"]
				claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", &frame)
				if err != nil || claim == nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(f.ctx)
				defer cancel()
				if tc.name == "rollback after reservation" {
					time.Sleep(29 * time.Second)
					f.db.now -= lease
				}
				applies := 0
				f.b.store = &pollStore{Store: f.db, apply: func(ctx context.Context, c storage.Change) error {
					applies++
					if applies > 1 {
						t.Fatal("retried after cutoff")
					}
					switch tc.name {
					case "lease during backoff":
						time.Sleep(30*time.Second - time.Millisecond)
						return storage.ErrConflict
					case "rollback after reservation":
						time.Sleep(time.Second)
						return storage.ErrConflict
					case "cancel after conflict":
						cancel()
						return storage.ErrConflict
					case "unknown":
						return storage.ErrUnknown
					case "ambiguous conflict":
						return errors.Join(storage.ErrConflict, storage.ErrUnknown)
					case "full":
						return storage.ErrFull
					case "storage timeout":
						return context.DeadlineExceeded
					case "lost reply":
						f.db.loseReply = true
					}
					err := f.db.Apply(ctx, c)
					time.Sleep(31 * time.Second)
					if ctx.Err() != nil {
						t.Fatal("in-flight Apply lost caller context")
					}
					return err
				}}
				h, err := f.b.send(ctx, r, claim)
				if !errors.Is(err, tc.want) || calls != 1 || applies != 1 || (h != nil) != (tc.want == nil) {
					t.Fatalf("dispatches=%d Apply=%d settlement=%v err=%v", calls, applies, h, err)
				}
				rows := f.history(p.PublicationId)
				if tc.committed {
					if len(rows) != 2 || rows[1].Outcome != acknowledged || f.flow().InFlight != 0 {
						t.Fatal(rows)
					}
				} else if len(rows) != 1 || f.flow().InFlight != 1 {
					t.Fatal(rows)
				}
			})
		})
	}
}

func TestPushDeadlineBeforeSettlementApply(t *testing.T) {
	for _, name := range []string{"wall", "monotonic", "slow read", "clock jump"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, s := pushWorker(t, func() int { return 204 })
				id := f.publishUntil("short", f.db.now+500)
				f.bind("mail", normal)
				r := f.b.routes["mail"]
				claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", nil)
				if err != nil || claim == nil {
					t.Fatal(err)
				}
				switch name {
				case "slow read":
					f.b.store = &pollStore{Store: f.db, readDelay: time.Second}
				case "clock jump":
					slow := &pollStore{Store: f.db}
					f.b.store = &afterRead{Store: slow, key: rowKey(id, "mail"), run: func() {
						f.db.now += 499
						slow.readDelay = time.Second
					}}
				default:
					f.b.store = &afterRead{Store: f.db, key: flowKey("mail"), run: func() {
						// The lease and TTL expire between the owner check and Apply.
						if name == "wall" {
							f.db.now += 500
						} else {
							time.Sleep(500 * time.Millisecond)
						}
					}}
				}
				start, rev := time.Now(), f.db.revision
				if _, err := f.b.send(f.ctx, r, claim); !errors.Is(err, ErrStale) || f.db.revision != rev || f.db.next[s] != 0 || len(f.history(id)) != 1 {
					t.Fatalf("late settlement %v", err)
				}
				if name == "slow read" && time.Since(start) != 500*time.Millisecond ||
					name == "clock jump" && time.Since(start) != time.Millisecond {
					t.Fatalf("unbounded read took %v", time.Since(start))
				}
			})
		})
	}
}

type pushDeadlineProbe struct{ budget time.Duration }

func (p *pushDeadlineProbe) Send(ctx context.Context, _ []byte, _ *uint64) (int, uint64, error) {
	d, _ := ctx.Deadline()
	p.budget = time.Until(d)
	return 204, 0, nil
}

func TestPushHTTPBudgetIncludesReservationDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := new(pushDeadlineProbe)
		f := policyFixture(t, func(s *Subscription) {
			s.PullClientURI, s.Push = "", sender
		})
		f.publish("rollback")
		f.bind("mail", normal)
		r := f.b.routes["mail"]
		f.b.store = &pollStore{Store: f.db, apply: func(ctx context.Context, c storage.Change) error {
			err := f.db.Apply(ctx, c)
			time.Sleep(29 * time.Second)
			f.db.now -= lease
			return err
		}}
		claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", nil)
		if err != nil || claim == nil {
			t.Fatal(err)
		}
		f.b.store = f.db
		if _, err := f.b.send(f.ctx, r, claim); err != nil || sender.budget != time.Second {
			t.Fatalf("remaining HTTP budget = %v, err %v", sender.budget, err)
		}
	})
}

func TestPushObservationCannotMoveCutoffAfterRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		f, s := pushWorker(t, func() int {
			calls++
			time.Sleep(time.Millisecond)
			return 204
		})
		id := f.publishUntil("paused", f.db.now+500)
		f.bind("mail", normal)
		r := f.b.routes["mail"]
		claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", nil)
		if err != nil || claim == nil {
			t.Fatal(err)
		}
		sampled := false
		f.b.now = func() int64 {
			if calls > 0 && !sampled {
				sampled = true
				// One millisecond remained at observation. The worker
				// resumes two milliseconds later with the clock rolled back.
				wall := f.db.now + 499
				time.Sleep(2 * time.Millisecond)
				return wall
			}
			return f.db.now
		}
		rev := f.db.revision
		_, err = f.b.send(f.ctx, r, claim)
		if !errors.Is(err, ErrStale) || calls != 1 || !sampled || f.db.revision != rev || f.db.next[s] != 0 || len(f.history(id)) != 1 {
			t.Fatalf("settled after cutoff: calls=%d rev=%d next=%d err=%v", calls, f.db.revision, f.db.next[s], err)
		}
	})
}
