package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/camp/workerpool"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

func TestScaleVectors(t *testing.T) {
	data, err := os.ReadFile("testdata/scale.tsv")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 200 {
		t.Fatalf("cases %d", len(lines))
	}
	for _, line := range lines {
		v := strings.Fields(line)
		var n, s, b uint64
		var same, quiet, want, got bool
		switch v[0] {
		case "quota":
			_, err = fmt.Sscanf(line, "quota %d %d %d %t", &n, &s, &b, &want)
			got = Fits(n, s, 64, 33, 8194, b)
		case "grow":
			_, err = fmt.Sscanf(line, "grow %d %d %t %t %t", &n, &s, &same, &quiet, &want)
			got = grow(2, uint32(n), 1, s, 2, same, quiet)
		case "index":
			_, err = fmt.Sscanf(line, "index %d %t", &n, &want)
			got = validIndex(8194, 1, int(n))
		case "slot":
			_, err = fmt.Sscanf(line, "slot %d %d %d", &n, &s, &b)
			got = uint64(wireSlot((int(n)+7)/8, int(s))) == b
			want = true
		case "pin":
			_, err = fmt.Sscanf(line, "pin %d %d %d %t %t %t", &n, &s, &b, &same, &quiet, &want)
			p := storage.Progress{Epoch: n, Generation: s, RoutingRevision: b}
			if same {
				p.Owner = "mine"
			}
			if quiet {
				p.Incarnation = []byte("c")
			}
			got = samePin(storage.Member{Epoch: 1, Generation: 1, RoutingRevision: 2, Owner: "mine", Incarnation: []byte("c")}, p)
		default:
			t.Fatal(line)
		}
		if err != nil || got != want {
			t.Fatalf("model %q got %t %v", line, got, err)
		}
	}
}

func TestScalePressure(t *testing.T) {
	r := receiver{assignments: []*assignment{{}}, backoff: 250 * time.Millisecond}
	for _, e := range []error{storage.ErrFull, storage.ErrUnavailable} {
		err := r.handle(t.Context(), nil, &storage.Delivery{Err: e})
		next := r.retry(t.Context(), err)
		if !errors.Is(err, e) || next.Err != nil || !next.More || next.RetryAt.IsZero() {
			t.Fatal("terminal pressure", e, err, next)
		}
	}
}

func TestScaleWireOrder(t *testing.T) {
	for _, n := range []int{1, 7, 8, 9, 66, 258, 514, 8192, 8194} {
		active := make([]*assignment, n)
		ids := map[*assignment]int{}
		for i := range active {
			active[i] = new(assignment)
			ids[active[i]] = i
		}
		width := (n + 7) / 8
		wire := interleave(active)
		if len(wire) != n {
			t.Fatal("truncated wire", n, len(wire))
		}
		for i, a := range wire {
			index, ok := ids[a]
			if !ok || i < 8 && i*width < n && index != i*width {
				t.Fatal("duplicate or misordered member", n, i, index)
			}
			delete(ids, a)
		}
		if len(ids) > 0 {
			t.Fatal("missing wire member", n)
		}
	}
}

func TestScaleCutover(t *testing.T) {
	f := newFixture(t)
	delete(f.db.rows, "manifest")
	bindings := func(n uint32, r uint64) map[string]Binding {
		return map[string]Binding{"jobs": {n, r}, "retry-mail": {n, r}}
	}
	old, err := Configured(f.ctx, f.db, "flint", f.topics, bindings(2, 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	oldmeta := old.meta
	f.topics[0].Subscriptions[0].Partitions = 257
	state := storage.Progress{Partitions: 257, Principals: []string{"whistle"}, Incarnation: []byte("cluster")}
	control := &storage.Controls{Inspect: func(_ context.Context, m []storage.Member) ([]storage.Progress, error) {
		if len(m) != 514 || m[513].Scope.Partition != 256 {
			t.Fatal("truncated activation")
		}
		p := make([]storage.Progress, len(m))
		for i := range p {
			p[i] = state
		}
		return p, nil
	}}
	start := func(next map[string]Binding) (*Broker, error) {
		return Configured(f.ctx, f.db, "flint", f.topics, next, control)
	}
	bad := bindings(257, 2)
	bad["retry-mail"] = Binding{257, 1}
	if _, err := start(bad); err == nil {
		t.Fatal("accepted mixed routing revision")
	}
	state.End = 1
	if _, err := start(bindings(257, 2)); err == nil {
		t.Fatal("lost native obligation")
	}
	state.End = 0
	for _, k := range []string{"schedule/pending", "body/retry"} {
		f.db.rows[k] = storage.Record{Key: k, Revision: []byte{1}}
		if _, err := start(bindings(257, 2)); err == nil {
			t.Fatal("lost obligation", k)
		}
		delete(f.db.rows, k)
	}
	expanded, err := start(bindings(257, 2))
	if err != nil {
		t.Fatal(err)
	}
	stale := old.transaction(f.ctx)
	stale.put("schedule/stale", 1)
	if err := old.apply(f.ctx, stale.change); !errors.Is(err, storage.ErrConflict) {
		t.Fatal("stale schedule crossed cutover", err)
	}
	restart, err := start(bindings(257, 2))
	if err != nil || expanded.meta.Namespace != oldmeta.Namespace || !bytes.Equal(restart.meta.SigningKey, oldmeta.SigningKey) {
		t.Fatal("lost existing history", err)
	}
	if _, err := start(bindings(257, 1)); err == nil {
		t.Fatal("accepted revision rollback")
	}
}

type testWatch struct {
	ctx     context.Context
	changes chan []int
}

func (w *testWatch) Receive() ([]int, error) {
	select {
	case <-w.ctx.Done():
		return nil, w.ctx.Err()
	case view := <-w.changes:
		return view, nil
	}
}
func (w *testWatch) Close() error { return nil }

func TestScaleAllocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		input := make(chan []int)
		var batches, release int
		f.b.control = &storage.Controls{Consumer: "consumer", Watch: func(ctx context.Context, m []storage.Member) (storage.Watch, error) {
			if len(m) != 4 {
				return nil, errors.New("truncated watch")
			}
			return &testWatch{ctx, input}, nil
		}, Inspect: func(_ context.Context, m []storage.Member) ([]storage.Progress, error) {
			batches++
			states := make([]storage.Progress, len(m))
			for i := range states {
				states[i] = storage.Progress{Incarnation: []byte("cluster"), Epoch: 3, Generation: 2, LeaseActive: true, Owner: "consumer", Assigned: "consumer", Managed: true}
			}
			return states, nil
		}, Release: func(ctx context.Context, pins []storage.Member) []error {
			release++
			if len(pins) != 3 || pins[0].Epoch != 3 || pins[0].Generation != 2 || pins[0].Owner != "consumer" {
				t.Errorf("wrong cleanup %+v", pins)
			}
			return make([]error, len(pins))
		}}
		p, err := workerpool.New(workerpool.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		s := &receiverFixture{in: make(chan *storage.Delivery)}
		if err = f.b.Register(p, p.Register, NewPushPermits(workerpool.DefaultLimits().Workers), false); err != nil {
			t.Fatal(err)
		}
		brokers := map[string]*Broker{"flint": f.b}
		if err = RegisterReceiver(p, brokers, s.open, p.Register); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- p.Run(t.Context()) }()
		input <- nil
		synctest.Wait()
		if !p.Ready() || s.opened.Load() != 0 || batches != 0 {
			t.Fatal("standby subscribed")
		}
		input <- []int{0, 2}
		synctest.Wait()
		if len(s.members) != 2 || s.members[1].Scope != f.b.scopes[2] || s.members[0].Generation != 2 {
			t.Fatal("unexpected selection")
		}
		input <- nil
		synctest.Wait()
		time.Sleep(time.Minute)
		if s.closed != 1 || batches != 1 {
			t.Fatal("polling or stale subscription")
		}
		input <- []int{3}
		synctest.Wait()
		if len(s.members) != 1 || s.members[0].Scope != f.b.scopes[3] {
			t.Fatal("stale watch after gap")
		}
		p.Quiesce()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := ReleaseAssignments(t.Context(), brokers); err != nil || release != 1 || batches != 3 {
			t.Fatal("batch release", err, batches, release)
		}
	})
}

// A partial batch and a lost reply leave one live, unchanged lease.
// Never replay a confirmed release, an expired lease, or a new owner.
func TestScaleBatchRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		controls := &storage.Controls{Consumer: "me"}
		f.b.control = controls
		all := make([]*assignment, len(f.b.scopes))
		for i, s := range f.b.scopes {
			all[i] = &assignment{b: f.b, scope: s, generation: 3, owner: "me", attempted: true}
		}
		inspections, releases := 0, 0
		controls.Inspect = func(_ context.Context, m []storage.Member) ([]storage.Progress, error) {
			inspections++
			if inspections == 1 && len(m) != 4 || inspections == 2 && len(m) != 3 {
				t.Fatalf("inspection %d size %d", inspections, len(m))
			}
			out := make([]storage.Progress, len(m))
			for i := range out {
				out[i] = storage.Progress{Owner: "me", Assigned: "me", Managed: true, Generation: 3, Epoch: 7, RoutingRevision: 2, LeaseActive: true, Incarnation: []byte("cluster")}
			}
			if inspections == 2 {
				out[0].LeaseActive = false
				out[1].Owner = "other"
				out[1].Epoch++
			}
			return out, nil
		}
		controls.Release = func(_ context.Context, m []storage.Member) []error {
			releases++
			if releases == 1 {
				return []error{nil, storage.ErrUnavailable, storage.ErrUnavailable, storage.ErrUnavailable}
			}
			if len(m) != 1 || m[0].Scope != all[3].scope || m[0].Generation != 3 || m[0].Epoch != 7 || m[0].RoutingRevision != 2 || m[0].Owner != "me" || string(m[0].Incarnation) != "cluster" {
				t.Fatal("release switched pins", m)
			}
			return []error{nil}
		}
		if err := releaseAll(f.ctx, all); err != nil || inspections != 2 || releases != 2 {
			t.Fatal(err, inspections, releases)
		}
	})
}

func TestScaleBatchSpread(t *testing.T) {
	pins := make([]storage.Member, 8194)
	for i := range pins {
		pins[i].Epoch = uint64(i + 1)
	}
	seen := make(map[uint64]bool)
	calls := 0
	send := func(ctx context.Context, m []storage.Member) []error {
		if len(m) > 1024 || calls == 0 && m[1].Epoch != 1026 {
			t.Fatal("unbounded or adjacent batch", len(m))
		}
		calls++
		out := make([]error, len(m))
		for i, p := range m {
			if seen[p.Epoch] {
				t.Fatal("duplicate pin", p.Epoch)
			}
			seen[p.Epoch] = true
			if p.Epoch%5 == 0 {
				out[i] = storage.ErrUnavailable
			}
		}
		return out
	}
	results := releasePinned(t.Context(), pins, send)
	if len(results) != len(pins) || len(seen) != len(pins) || calls != 9 {
		t.Fatal("incomplete handoff", len(seen), calls)
	}
	for i, e := range results {
		if (e != nil) != (pins[i].Epoch%5 == 0) {
			t.Fatal("wrong result position", i)
		}
	}
}
