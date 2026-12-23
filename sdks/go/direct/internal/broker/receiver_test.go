package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/camp/workerpool"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

type receiverFixture struct {
	ctx                                 context.Context
	in                                  chan *storage.Delivery
	members                             []storage.Member
	closed, refreshed, parked, released int
	opened, resumed                     atomic.Int32
}

func (s *receiverFixture) open(ctx context.Context, members []storage.Member) (storage.Receiver, error) {
	s.ctx = ctx
	s.members = members
	s.opened.Add(1)
	return s, nil
}
func (s *receiverFixture) Receive() (*storage.Delivery, error) {
	select {
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	case d := <-s.in:
		if d == nil {
			return nil, errors.New("transport failure")
		}
		return d, nil
	}
}
func (s *receiverFixture) Close() error { s.closed++; return nil }
func (s *receiverFixture) Refresh(i int, e uint64) error {
	if i != 0 || e != 0 {
		return errors.New("bad inspected epoch or index")
	}
	s.refreshed++
	return nil
}
func (s *receiverFixture) delivery(index int, f *storage.Frame) *storage.Delivery {
	return &storage.Delivery{Index: index, Epoch: 1, Frame: f, Release: func() { s.released++ }, Park: func() func() { s.parked++; return func() { s.resumed.Add(1) } }}
}

func TestReceiverVectors(t *testing.T) {
	data, err := os.ReadFile("testdata/receiver.tsv")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 23 {
		t.Fatal("incomplete receiver corpus")
	}
	for _, line := range lines {
		fields := strings.Fields(line)
		n, err := strconv.Atoi(fields[1])
		if err != nil {
			t.Fatal(err)
		}
		if fields[0] == "size" {
			if fmt.Sprint(validSet(n)) != fields[2] {
				t.Fatal(line)
			}
			continue
		}
		t.Run(strings.Join(fields[1:], "-"), func(t *testing.T) {
			f := newFixture(t)
			f.publish("sample")
			a := &assignment{b: f.b, owner: "test", scope: f.b.routes["mail"].lane(normal, 1)}
			busy := fields[3] == "true"
			if busy {
				a.head.Store(&transportHead{})
			}
			s := new(receiverFixture)
			d := s.delivery(n, nil)
			switch fields[2] {
			case "data":
				d.Frame = &f.db.logs["jobs"][0]
			case "fenced":
				d = &storage.Delivery{Index: n, Err: storage.ErrAssignmentChanged}
			case "failure":
				d = &storage.Delivery{Index: n, Err: errors.New("expired")}
			case "empty":
			default:
				t.Fatal(line)
			}
			r := receiver{assignments: []*assignment{a}}
			result := r.handle(f.ctx, s, d)
			if a.pending != nil {
				if s.parked != 0 || s.released != 0 {
					t.Fatal("early credit return")
				}
				a.progress(f.ctx)
			}
			got := ""
			switch {
			case errors.Is(result, errMember) && n >= len(r.assignments):
				got = "reject"
			case errors.Is(result, errMember):
				got = "stop"
			case result != nil:
				t.Fatal(result)
			case s.refreshed == 1:
				got = "refresh"
			case s.released == 1:
				got = "release"
			case s.parked == 1 && busy:
				got = "park"
			case s.parked == 1 && a.head.Load() != nil && a.head.Load().bindErr == nil:
				got = "bind"
			}
			expectedCredits := 1
			if d.Err != nil {
				expectedCredits = 0
			}
			if got != fields[4] || s.resumed.Load() != 0 || s.parked+s.released != expectedCredits || f.db.next[a.scope] != 0 {
				t.Fatalf("%s got %q %+v", line, got, s)
			}
		})
	}
}

type observedStore struct {
	*memoryStore
	inspections int
	blocked     chan struct{}
	entered     chan struct{}
}

func (s *observedStore) Apply(ctx context.Context, change storage.Change) error {
	if s.blocked != nil {
		s.entered <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.blocked:
		}
	}
	return s.memoryStore.Apply(ctx, change)
}
func (s *observedStore) Inspect(ctx context.Context, scope storage.Scope) (storage.Progress, error) {
	s.inspections++
	return s.memoryStore.Inspect(ctx, scope)
}

func runReceiver(t *testing.T, workers int, names ...string) (*receiverFixture, map[string]*fixture, *workerpool.Pool) {
	t.Helper()
	limits := workerpool.DefaultLimits()
	limits.Workers, limits.Controls, limits.Streams, limits.Queue = workers, 1, 1, 1
	pool, err := workerpool.New(limits)
	if err != nil {
		t.Fatal(err)
	}
	brokers := map[string]*Broker{}
	permits := NewPushPermits(workers)
	fixtures := map[string]*fixture{}
	for _, ns := range names {
		f := newFixture(t)
		delete(f.db.rows, "manifest")
		f.b, err = New(f.ctx, &observedStore{memoryStore: f.db}, ns, f.topics)
		if err != nil {
			t.Fatal(err)
		}
		f.b.now = func() int64 { return f.db.now }
		if err = f.b.Register(pool, pool.Register, permits, false); err != nil {
			t.Fatal(err)
		}
		brokers[ns] = f.b
		fixtures["whistle."+ns] = f
	}
	s := &receiverFixture{in: make(chan *storage.Delivery)}
	if err := RegisterReceiver(pool, brokers, s.open, pool.Register); err != nil {
		t.Fatal(err)
	}
	if pool.Stats().Running != 0 || s.opened.Load() != 0 {
		t.Fatal("work before activation")
	}
	done := make(chan error, 1)
	go func() { done <- pool.Run(t.Context()) }()
	t.Cleanup(func() {
		pool.Quiesce()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if s.closed != int(s.opened.Load()) {
			t.Error("unjoined receiver")
		}
	})
	synctest.Wait()
	return s, fixtures, pool
}
func TestNamespaceReceiver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, fixtures, pool := runReceiver(t, 1, "a", "b", "c", "d", "e", "f", "g", "h", "i", "j")
		if len(s.members) != 40 {
			t.Fatal(len(s.members))
		}
		before := map[string]int{}
		for k, f := range fixtures {
			before[k] = f.b.store.(*observedStore).inspections
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		stats := pool.Stats()
		if stats.Used.Receivers != 1 || stats.Used.Streams != 0 || stats.Used.Workers != 0 || stats.Queued > 1 || s.opened.Load() != 1 {
			t.Fatal(stats, s.opened.Load())
		}
		for k, f := range fixtures {
			if before[k] != f.b.store.(*observedStore).inspections {
				t.Fatal("periodic delivery scan", k)
			}
			f.publish("identical")
		}
		owners := map[string]bool{}
		for i, m := range s.members {
			f := fixtures[m.Keyspace]
			if f == nil || m.Owner == "" || owners[m.Owner] || string(m.Incarnation) != "cluster" {
				t.Fatal(m)
			}
			owners[m.Owner] = true
			if m.Scope != f.b.routes["mail"].lane(normal, 1) {
				continue
			}
			s.in <- s.delivery(i, &f.db.logs["jobs"][0])
			synctest.Wait()
			c, err := cursorFor(f.b.transaction(f.ctx), m.Scope)
			if err != nil || c.ID == "" || c.Next != 0 {
				t.Fatal("pending Pull head", i, c, err)
			}
			for _, a := range f.b.assignments {
				if a.scope == m.Scope {
					h := a.head.Load()
					if h == nil || h.frame.Payload != nil || h.frame.Key != "" {
						t.Fatal("body retained or missing head")
					}
				}
			}
		}
		if s.parked != 10 || s.resumed.Load() != 0 || s.released != 0 {
			t.Fatal(s.parked, s.resumed.Load(), s.released)
		}
		for _, f := range fixtures {
			f.ack(f.pull("mail", normal).Receipt)
			synctest.Wait()
			if f.db.next[f.b.routes["mail"].lane(normal, 1)] != 1 {
				t.Fatal("physical ACK missing")
			}
		}
		if s.resumed.Load() != 10 {
			t.Fatal(s.resumed.Load())
		}
	})
}

// Closing a generation drops only its resume hooks. Delayed and live
// application work continue to occupy one head each until the next decision.
func TestReceiverReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, fixtures, _ := runReceiver(t, 1, "flint")
		f := fixtures["whistle.flint"]
		scope := f.b.routes["mail"].lane(normal, 1)
		i := -1
		for n, m := range s.members {
			if m.Scope == scope {
				i = n
			}
		}
		if i < 0 {
			t.Fatal("missing source")
		}
		f.publish("first")
		frame := &f.db.logs["jobs"][0]
		f.db.fail = storage.ErrUnknown
		s.in <- s.delivery(i, frame)
		synctest.Wait()
		time.Sleep(249 * time.Millisecond)
		synctest.Wait()
		if s.resumed.Load() != 0 || s.parked != 1 || f.db.next[scope] != 0 {
			t.Fatal("bind failure resumed before retry")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if s.resumed.Load() != 1 {
			t.Fatal("failed bind lost replay")
		}
		s.in <- s.delivery(i, frame)
		synctest.Wait()
		receipt := f.pull("mail", normal).Receipt
		owner := s.members[i].Owner
		s.in <- nil
		synctest.Wait()
		if s.closed != 1 || s.opened.Load() != 1 {
			t.Fatal("retry before join or backoff")
		}
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		if s.opened.Load() != 2 || s.members[i].Owner != owner {
			t.Fatal("owner changed")
		}
		s.in <- s.delivery(i, frame)
		synctest.Wait()
		if s.parked != 3 || s.resumed.Load() != 1 || f.db.next[scope] != 0 {
			t.Fatal("duplicate head was dispatched or ACKed")
		}
		f.ack(receipt)
		synctest.Wait()
		if s.resumed.Load() != 2 || f.db.next[scope] != 1 {
			t.Fatal("latest resume was lost")
		}
	})
}

func TestReceiverBlockedBind(t *testing.T) {
	for _, workers := range []int{1, 2} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, fixtures, pool := runReceiver(t, workers, "a", "b")
				slow, fast := fixtures["whistle.a"], fixtures["whistle.b"]
				slow.publish("first")
				fast.publish("second")
				gate := slow.b.store.(*observedStore)
				gate.blocked = make(chan struct{})
				gate.entered = make(chan struct{}, 8)
				unblock := sync.OnceFunc(func() { close(gate.blocked) })
				defer unblock()
				var returned atomic.Int32
				feed := func(f *fixture) {
					t.Helper()
					for i, m := range s.members {
						if fixtures[m.Keyspace] != f || m.Scope != f.b.routes["mail"].lane(normal, 1) {
							continue
						}
						d := s.delivery(i, &f.db.logs["jobs"][0])
						d.Park = func() func() { returned.Add(1); return func() {} }
						select {
						case s.in <- d:
						case <-time.After(time.Second):
							t.Fatal("reader blocked behind slow bind")
						}
						return
					}
					t.Fatal("missing member")
				}
				feed(slow)
				select {
				case <-gate.entered:
				case <-time.After(time.Second):
					t.Fatal("missing slow bind")
				}
				feed(fast)
				synctest.Wait()
				scope := fast.b.routes["mail"].lane(normal, 1)
				c, err := cursorFor(fast.b.transaction(fast.ctx), scope)
				if err != nil {
					t.Fatal(err)
				}
				if workers == 2 {
					if c.ID == "" || returned.Load() != 1 {
						t.Fatal("unrelated bind did not finish")
					}
					fast.ack(fast.pull("mail", normal).Receipt)
					synctest.Wait()
					if fast.db.next[scope] != 1 {
						t.Fatal("unrelated ACK blocked")
					}
				} else if c.ID != "" || returned.Load() != 0 {
					t.Fatal("early bind or early credit return")
				}
				pool.Quiesce()
				synctest.Wait()
				if s.closed != 0 {
					t.Fatal("closed before admitted bind returned")
				}
				unblock()
				synctest.Wait()
				if s.closed != 1 || returned.Load() != 2 || slow.db.next[scope] != 0 {
					t.Fatal("teardown lost credit or ACKed an unfinished head")
				}
				if workers == 1 {
					c, err = cursorFor(fast.b.transaction(fast.ctx), scope)
					if err != nil || c.ID != "" {
						t.Fatal("queued bind admitted after seal")
					}
				}
			})
		})
	}
}

type invalidPlan struct{ receiverFixture }

func (s *invalidPlan) Receive() (*storage.Delivery, error) { return nil, storage.ErrInvalidReceiver }

func TestReceiverInvalidPlan(t *testing.T) {
	for _, onOpen := range []bool{true, false} {
		t.Run(fmt.Sprint(onOpen), func(t *testing.T) {
			f := newFixture(t)
			pool, err := workerpool.New(workerpool.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			if err := f.b.Register(pool, pool.Register, NewPushPermits(workerpool.DefaultLimits().Workers), false); err != nil {
				t.Fatal(err)
			}
			calls := 0
			s := new(invalidPlan)
			open := func(context.Context, []storage.Member) (storage.Receiver, error) {
				calls++
				if onOpen {
					return nil, storage.ErrInvalidReceiver
				}
				return s, nil
			}
			if err := RegisterReceiver(pool, map[string]*Broker{"flint": f.b}, open, pool.Register); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := pool.Run(ctx); !errors.Is(err, storage.ErrInvalidReceiver) || calls != 1 || pool.Ready() || (!onOpen && s.closed != 1) {
				t.Fatalf("err=%v opens=%d closes=%d", err, calls, s.closed)
			}
		})
	}
}
