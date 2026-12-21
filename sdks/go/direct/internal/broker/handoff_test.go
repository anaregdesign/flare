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
	if len(lines) != 48 {
		t.Fatal("incomplete handoff corpus")
	}
	for _, line := range lines {
		fields := strings.Fields(line)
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
			err := a.release(ctx)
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
	if err := a.release(t.Context()); !errors.Is(err, storage.ErrUnknown) || s.calls != 1 {
		t.Fatalf("ambiguous release: %v %+v", err, s)
	}
	s.calls = 0
	s.after = &storage.Progress{Owner: "peer", Epoch: 9, Next: 3, End: 4}
	if err := a.release(t.Context()); err != nil || s.calls != 1 || s.epoch != 7 {
		t.Fatalf("replayed against a successor: %v %+v", err, s)
	}
	s.inspectErr = storage.ErrUnknown
	if err := a.release(t.Context()); !errors.Is(err, storage.ErrUnknown) || s.calls != 1 {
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

func (s *fencedStore) Receive(context.Context, storage.Scope, string, func(uint64)) (storage.Frame, error) {
	return storage.Frame{}, storage.ErrAssignmentChanged
}
func (s *fencedStore) Ack(context.Context, storage.Scope, string, []byte) error {
	return storage.ErrAssignmentChanged
}

func TestFencedTransport(t *testing.T) {
	s := new(fencedStore)
	a := assignment{b: &Broker{store: s}, backoff: 4 * time.Second}
	if r := a.receive(t.Context()); r.Next.IsZero() || !r.RetryAt.IsZero() || a.backoff != 250*time.Millisecond {
		t.Fatalf("pinned stale opening entered hard backoff: %+v", r)
	}
	a.head.Store(&transportHead{settled: true})
	if r := a.progress(t.Context()); !r.RetryAt.IsZero() || a.head.Load() != nil {
		t.Fatalf("stale ACK retained a token or delayed progress: %+v", r)
	}
}
