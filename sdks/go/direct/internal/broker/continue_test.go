package broker

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

type boundedSender func(offer *uint64) (int, uint64, error)

func (s boundedSender) Send(_ context.Context, _ []byte, offer *uint64) (int, uint64, error) {
	return s(offer)
}

func continueFixture(t *testing.T, sender Sender, limit uint32) *fixture {
	t.Helper()
	return policyFixture(t, func(s *Subscription) {
		s.Push, s.PullClientURI, s.MaxContinuations = sender, "", limit
		s.Retry = DefaultRetryPolicy()
		s.Retry.MaxAttempts = 2
	})
}

func TestContinueManifest(t *testing.T) {
	for _, initial := range []uint32{0, 1, 65535} {
		f := continueFixture(t, &testSender{status: 204}, initial)
		f.restart()
		for _, next := range []uint32{0, 1, 65535, 65536} {
			f.topics[0].Subscriptions[0].MaxContinuations = next
			if _, err := New(f.ctx, f.db, "flint", f.topics); (err == nil) != (initial == next) {
				t.Fatalf("manifest %d -> %d: %v", initial, next, err)
			}
		}
	}
}

func (f *fixture) pushClaim(lane pb.Lane) *reservation {
	f.t.Helper()
	res, _, err := f.b.reserve(f.ctx, f.b.routes["mail"], lane, 1, "native", nil)
	if err != nil || res == nil {
		f.t.Fatalf("reservation %v %v", res, err)
	}
	return res
}

func (f *fixture) sendClaim(lane pb.Lane) *pb.HistoryRecord {
	f.t.Helper()
	res := f.pushClaim(lane)
	h, err := f.b.send(f.ctx, f.b.routes["mail"], res)
	if err != nil {
		f.t.Fatal(err)
	}
	return h
}

func TestContinueBackoffLimitRedrive(t *testing.T) {
	n := 0
	f := continueFixture(t, boundedSender(func(offer *uint64) (int, uint64, error) {
		n++
		want := []uint64{0, 1, 1, 2, 2, 3}
		if n > len(want) || offer == nil || *offer != want[n-1] {
			t.Fatalf("offer on call %d: %v", n, offer)
		}
		if n == 2 {
			return 503, 0, nil
		}
		if n == 6 {
			return 204, 0, nil
		}
		return 409, *offer + 1, nil
	}), 2)
	ttl := f.db.now + 60000
	id := f.publishUntil("resume", ttl)
	f.bind("mail", normal)
	h := f.sendClaim(normal)
	if h.Outcome != pb.State_STATE_CONTINUED || h.Checkpoint != 1 || h.RetryAt != f.db.now || h.SettledNext != 0 {
		t.Fatal(h)
	}
	h = f.sendClaim(normal)
	if h.Outcome != waiting || h.FailureCount != 1 || h.RetryAt != f.db.now+1000 {
		t.Fatal(h)
	}
	f.db.now = h.RetryAt
	f.restart()
	h = f.sendClaim(normal)
	if h.ContinuationCount != 2 || h.FailureCount != 1 || h.Checkpoint != 2 {
		t.Fatal(h)
	}
	h = f.sendClaim(normal)
	if h.Outcome != held || h.FailureCount != 2 || h.Checkpoint != 2 || h.Attempt != 4 || h.SettledNext != 1 {
		t.Fatal(h)
	}
	dl, err := f.b.GetDeadLetter(f.ctx, "mail-operator", &pb.GetDeadLetterRequest{DeadLetterId: h.DeadLetterId})
	if err != nil {
		t.Fatal(err)
	}
	f.cleanup(normal)
	if _, err := f.b.Redrive(f.ctx, "mail-operator", redriveRequest(dl.DeadLetter)); err != nil {
		t.Fatal(err)
	}
	f.bind("mail", redrive)
	h = f.sendClaim(redrive)
	if h.Attempt != 1 || h.Cycle != 1 || h.ContinuationCount != 1 || h.FailureCount != 0 || h.Checkpoint != 3 || h.DeliveryId == dl.DeadLetter.DeliveryId {
		t.Fatal(h)
	}
	if x, err := f.b.visible(f.ctx, id, "mail"); err != nil || x.TTL != ttl {
		t.Fatal(x, err)
	}
	f.cleanup(redrive)
	if n != 6 || f.flow().InFlight != 0 {
		t.Fatal(n)
	}
}

func TestContinueRecovery(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(map[bool]string{true: "lost", false: "unknown"}[commit], func(t *testing.T) {
			calls, applies := 0, 0
			f := continueFixture(t, boundedSender(func(offer *uint64) (int, uint64, error) {
				calls++
				if offer == nil || *offer != 0 {
					t.Fatal("wrong offer")
				}
				return 409, 42, nil
			}), 1)
			id := f.publish("ambiguous").PublicationId
			frame := f.bind("mail", normal)
			r := f.b.routes["mail"]
			res := f.pushClaim(normal)
			controller, err := New(f.ctx, f.db, "flint", f.topics)
			if err != nil {
				t.Fatal(err)
			}
			f.b.store = &pollStore{Store: f.db, apply: func(ctx context.Context, c storage.Change) error {
				applies++
				switch applies {
				case 1: // A second broker changes the flow revision after the read.
					if _, err := controller.SetPaused(ctx, "mail-operator", pauseRequest("stop", 0, true)); err != nil {
						t.Fatal(err)
					}
				case 2:
					if !commit {
						return storage.ErrUnknown
					}
					f.db.loseReply = true
				default:
					t.Fatal("replayed ambiguous Apply")
				}
				return f.db.Apply(ctx, c)
			}}
			h, err := f.b.send(f.ctx, r, res)
			if commit {
				if err != nil || h.Outcome != pb.State_STATE_CONTINUED || h.Checkpoint != 42 || h.SettledNext != frame.Offset {
					t.Fatal(h, err)
				}
			} else if !errors.Is(err, storage.ErrUnknown) || h != nil {
				t.Fatal(h, err)
			}
			retry := outcome{receipt: res.receipt, nonce: res.nonce, reason: pb.Reason_REASON_HTTP_REJECTED, status: 409, pushLease: res.pushLease, marker: 43}
			if _, err := f.b.settle(f.ctx, r, retry); !errors.Is(err, ErrStale) {
				t.Fatal("reused response", err)
			}
			if _, err := f.b.send(f.ctx, r, res); !errors.Is(err, ErrStale) {
				t.Fatal("reused dispatch", err)
			}
			f.restart()
			if _, err := f.b.settle(f.ctx, r, retry); !errors.Is(err, ErrStale) {
				t.Fatal("recovered response", err)
			}
			if claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "other", &frame); err != nil || claim != nil {
				t.Fatal("recovered dispatch", err)
			}
			if calls != 1 || applies != 2 {
				t.Fatal(calls, applies)
			}
			if !commit {
				if f.flow().InFlight != 1 || len(f.history(id)) != 1 {
					t.Fatal("uncertain uncommitted close released permit")
				}
				f.db.now = res.delivery.Deadline
				f.b.sweep(f.ctx)
			}
			rows := f.history(id)
			if len(rows) != 2 || f.flow().InFlight != 0 || f.db.next[r.lane(normal, 1)] != 0 {
				t.Fatal(rows)
			}
			if commit && (rows[1].Checkpoint != 42 || rows[1].FailureCount != 0) || !commit && (rows[1].Checkpoint != 0 || rows[1].FailureCount != 1 || rows[1].ReasonCode != pb.Reason_REASON_LEASE_EXPIRED) {
				t.Fatal(rows[1])
			}
		})
	}
}

func TestContinueExpiry(t *testing.T) {
	var f *fixture
	f = continueFixture(t, boundedSender(func(*uint64) (int, uint64, error) {
		f.db.now += DefaultPushTimeout.Milliseconds()
		return 409, 1, nil
	}), 2)
	id := f.publishUntil("timeout", f.db.now+DefaultPushTimeout.Milliseconds()+1)
	f.bind("mail", normal)
	h := f.sendClaim(normal)
	if h.ReasonCode != pb.Reason_REASON_TRANSPORT_UNKNOWN || h.FailureCount != 1 || h.Checkpoint != 0 || h.RetryAt != f.db.now+1 {
		t.Fatal(h)
	}
	f.db.now++
	f.b.sweep(f.ctx)
	x, err := f.b.visible(f.ctx, id, "mail")
	if err != nil || x.State != ttlExpired || x.Attempt != 1 {
		t.Fatal(x, err)
	}
}

func TestContinueSingleDispatch(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	f := continueFixture(t, boundedSender(func(*uint64) (int, uint64, error) {
		close(entered)
		<-release
		return 409, math.MaxUint64, nil
	}), 1)
	f.publish("concurrent")
	f.bind("mail", normal)
	res := f.pushClaim(normal)
	r := f.b.routes["mail"]
	done := make(chan error, 1)
	go func() { _, err := f.b.send(f.ctx, r, res); done <- err }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("missing Push")
	}
	_, err := f.b.send(f.ctx, r, res)
	close(release)
	if first := <-done; first != nil || !errors.Is(err, ErrStale) {
		t.Fatal(first, err)
	}
}
