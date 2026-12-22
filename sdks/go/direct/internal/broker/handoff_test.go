package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

type handoffStore struct {
	storage.Store
	progress               storage.Progress
	after                  *storage.Progress
	inspectErr, releaseErr error
	calls                  int
	scope                  storage.Scope
	owner                  string
	epoch                  uint64
}

func (s *handoffStore) Inspect(context.Context, storage.Scope) (storage.Progress, error) {
	if s.calls > 0 && s.after != nil {
		return *s.after, s.inspectErr
	}
	return s.progress, s.inspectErr
}

func (s *handoffStore) Release(_ context.Context, scope storage.Scope, owner string, epoch uint64) error {
	s.scope, s.owner, s.epoch = scope, owner, epoch
	s.calls++
	return s.releaseErr
}

func TestHandoffVectors(t *testing.T) {
	v, err := os.ReadFile("testdata/handoff.tsv")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(v)), "\n")
	if len(lines) != 72 {
		t.Fatal("incomplete handoff corpus")
	}
	for _, line := range lines {
		fields := strings.Fields(line)
		if fields[0] == "retry" {
			if len(fields) != 6 {
				t.Fatal(line)
			}
			attempt, err := strconv.Atoi(fields[1])
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			if fields[2] == "false" {
				cancel()
			}
			failure := storage.ErrUnknown
			if fields[3] == "true" {
				failure = storage.ErrUnavailable
			}
			if fmt.Sprint(retryHandoff(attempt, ctx, failure, fields[4] == "true")) != fields[5] {
				t.Error(line)
			}
			cancel()
			continue
		}
		if len(fields) != 5 {
			t.Fatal(line)
		}
		epoch, err := strconv.ParseUint(fields[3], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		switch fields[0] {
		case "observe":
			last, err := strconv.ParseUint(fields[2], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			tick := new(acquisition)
			tick.epoch.Store(last)
			var a assignment
			if fields[1] == "true" {
				a.tick = tick
			}
			a.observe(epoch)
			if fmt.Sprint(tick.epoch.Load()) != fields[4] {
				t.Fatal(line)
			}
		case "release":
			ctx, cancel := context.WithCancel(t.Context())
			if fields[1] == "false" {
				cancel()
			}
			owner := "peer"
			if fields[2] == "true" {
				owner = "mine"
			}
			s := &handoffStore{progress: storage.Progress{Owner: owner, Epoch: epoch}}
			a := assignment{b: &Broker{store: s}, owner: "mine", scope: storage.Scope{Topic: "jobs", Group: "mail", Partition: 1}}
			err := releaseAll(ctx, []*assignment{&a})
			if !errors.Is(err, ctx.Err()) || fmt.Sprint(s.calls == 1) != fields[4] ||
				s.calls > 0 && (s.scope != a.scope || s.owner != a.owner || s.epoch != epoch) {
				t.Errorf("%s: %+v err=%v", line, s, err)
			}
			cancel()
		default:
			t.Fatal(line)
		}
	}
}

func TestHandoffUnconfirmed(t *testing.T) {
	s := &handoffStore{progress: storage.Progress{Owner: "mine", Epoch: 7, Next: 3, End: 4}, releaseErr: storage.ErrUnknown}
	a := assignment{b: &Broker{store: s}, owner: "mine"}
	if err := releaseAll(t.Context(), []*assignment{&a}); !errors.Is(err, storage.ErrUnknown) || s.calls != 1 {
		t.Fatalf("ambiguous release: %v %+v", err, s)
	}
	s.calls = 0
	s.after = &storage.Progress{Owner: "peer", Epoch: 9, Next: 3, End: 4}
	if err := releaseAll(t.Context(), []*assignment{&a}); err != nil || s.calls != 1 || s.epoch != 7 {
		t.Fatalf("replayed against a successor: %v %+v", err, s)
	}
	s.inspectErr = storage.ErrUnknown
	if err := releaseAll(t.Context(), []*assignment{&a}); !errors.Is(err, storage.ErrUnknown) || s.calls != 1 {
		t.Fatalf("missing inspection: %v %+v", err, s)
	}
}

func TestAcquisitionTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.topics[0].TickInterval = time.Minute
		f.restart()
		grant := f.b.auth("publisher").publishers["jobs"]
		tick := new(acquisition)
		a := assignment{tick: tick}
		step := f.b.tickStep(grant, tick)
		step(f.ctx)
		first := f.bind("mail", normal)
		f.ack(f.pull("mail", normal).Receipt)
		if err := f.db.Ack(f.ctx, f.b.routes["mail"].lane(normal, 1), "native", first.Token); err != nil {
			t.Fatal(err)
		}
		for _, e := range []uint64{0, 7, 7, 6} {
			a.observe(e)
		}
		f.db.loseReply = true
		step(f.ctx)
		a.observe(7)
		step(f.ctx)
		if len(f.db.logs["jobs"]) != 2 {
			t.Fatal("duplicate or missing acquisition")
		}
		f.bind("mail", normal)
		d := f.pull("mail", normal)
		m := d.Delivery.Message
		if m.Id != "whistle.tick.v1/assignment/7" || string(m.Data) != `{"assignment_epoch":7}` || m.Type != tickType || m.Source != "whistle" || m.ContentType != "application/json" {
			t.Fatal(m)
		}
		f.ack(d.Receipt)
		a.observe(8)
		step(f.ctx)
		f.db.now += 60000
		step(f.ctx)
		if len(f.db.logs["jobs"]) != 4 {
			t.Fatal("missed reacquisition or independent periodic schedule")
		}
	})
}

type fencedStore struct{ handoffStore }

func (s *fencedStore) Ack(context.Context, storage.Scope, string, []byte) error {
	return storage.ErrAssignmentChanged
}

func TestFencedTransport(t *testing.T) {
	s := new(fencedStore)
	a := assignment{b: &Broker{store: s}}
	a.head.Store(&transportHead{settled: true})
	if r := a.progress(t.Context()); !r.RetryAt.IsZero() || a.head.Load() != nil {
		t.Fatalf("stale ACK retained a token or delayed progress: %+v", r)
	}
}

type unavailableRoute struct {
	storage.Store
	inspectFailures, releaseFailures int
	inspections, releases            int
	after                            *storage.Progress
	failure, confirmationErr         error
	wrongRequest                     bool
}

func (s *unavailableRoute) Inspect(context.Context, storage.Scope) (storage.Progress, error) {
	s.inspections++
	if s.inspections <= s.inspectFailures {
		return storage.Progress{}, storage.ErrUnavailable
	}
	if s.releases != 0 {
		if s.confirmationErr != nil {
			return storage.Progress{}, s.confirmationErr
		}
		if s.after != nil {
			return *s.after, nil
		}
	}
	return storage.Progress{Owner: "mine", Epoch: 7, Incarnation: []byte("original")}, nil
}
func (s *unavailableRoute) Release(_ context.Context, scope storage.Scope, owner string, epoch uint64) error {
	s.releases++
	if owner != "mine" || epoch != 7 || scope != (storage.Scope{Topic: "jobs", Group: "mail", Partition: 1}) {
		s.wrongRequest = true
	}
	if s.releases <= s.releaseFailures {
		return storage.ErrUnavailable
	}
	return s.failure
}
func TestHandoffRetry(t *testing.T) {
	changed := &storage.Progress{Owner: "peer", Epoch: 9, Incarnation: []byte("original")}
	moved := &storage.Progress{Owner: "mine", Epoch: 8, Incarnation: []byte("original")}
	replaced := &storage.Progress{Owner: "mine", Epoch: 7, Incarnation: []byte("other")}
	for _, tc := range []struct {
		name            string
		store           unavailableRoute
		budget, elapsed time.Duration
		releases        int
		want            error
	}{
		{"inspect and release recover", unavailableRoute{inspectFailures: 1, releaseFailures: 1}, time.Second, 100 * time.Millisecond, 2, nil},
		{"bounded inspection", unavailableRoute{inspectFailures: 5}, time.Second, 150 * time.Millisecond, 0, storage.ErrUnavailable},
		{"bounded release", unavailableRoute{releaseFailures: 5}, time.Second, 150 * time.Millisecond, 3, storage.ErrUnavailable},
		{"deadline", unavailableRoute{releaseFailures: 1}, time.Millisecond, time.Millisecond, 1, context.DeadlineExceeded},
		{"lost reply then takeover", unavailableRoute{releaseFailures: 1, after: changed}, time.Second, 0, 1, nil},
		{"same owner new epoch", unavailableRoute{releaseFailures: 1, after: moved}, time.Second, 0, 1, nil},
		{"static lease expired", unavailableRoute{failure: storage.ErrAssignmentChanged}, time.Second, 0, 1, nil},
		{"new cluster", unavailableRoute{failure: storage.ErrAssignmentChanged, after: replaced}, time.Second, 0, 1, storage.ErrAssignmentChanged},
		{"unconfirmed fence", unavailableRoute{failure: storage.ErrAssignmentChanged, confirmationErr: storage.ErrUnknown}, time.Second, 0, 1, storage.ErrUnknown},
		{"unconfirmed failure", unavailableRoute{releaseFailures: 1, confirmationErr: storage.ErrUnknown}, time.Second, 0, 1, storage.ErrUnknown},
		{"permanent", unavailableRoute{failure: storage.ErrFull}, time.Second, 0, 1, storage.ErrFull},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &tc.store
				a := assignment{b: &Broker{store: s}, owner: "mine", scope: storage.Scope{Topic: "jobs", Group: "mail", Partition: 1}}
				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				start := time.Now()
				if err := releaseAll(ctx, []*assignment{&a}); !errors.Is(err, tc.want) || s.releases != tc.releases || s.wrongRequest || time.Since(start) != tc.elapsed {
					t.Fatalf("release=%v elapsed=%v route=%+v", err, time.Since(start), s)
				}
			})
		})
	}
}
