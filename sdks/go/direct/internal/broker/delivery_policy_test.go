package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func policyFixture(t *testing.T, configure func(*Subscription)) *fixture {
	t.Helper()
	f := newFixture(t)
	f.db.rows = make(map[string]storage.Record)
	configure(&f.topics[0].Subscriptions[0])
	f.restart()
	return f
}

func TestPolicyManifest(t *testing.T) {
	f := newFixture(t)
	f.topics[0].Subscriptions[0].Retry = DefaultRetryPolicy()
	f.restart() // Explicit defaults and omitted defaults have the same identity.
	for _, change := range []func(*Subscription){
		func(s *Subscription) { s.MaxInFlight = 1 },
		func(s *Subscription) { s.MinInterval = time.Millisecond },
		func(s *Subscription) { s.Retry.Jitter = true },
		func(s *Subscription) { s.Retry.MaxAttempts = 1 },
		func(s *Subscription) { s.Retry.InitialBackoff = 5 * time.Millisecond },
		func(s *Subscription) { s.Retry.MaxBackoff = time.Minute },
		func(s *Subscription) { s.Retry.Multiplier = 3 },
	} {
		saved := f.topics[0].Subscriptions[0]
		change(&f.topics[0].Subscriptions[0])
		if _, err := New(f.ctx, f.db, "flint", f.topics); err == nil {
			t.Fatal("accepted a second policy on the same history")
		}
		f.topics[0].Subscriptions[0] = saved
	}
}

func TestConfiguredRetryWindowAndReplay(t *testing.T) {
	for _, jitter := range []bool{false, true} {
		f := policyFixture(t, func(s *Subscription) {
			s.Retry = RetryPolicy{MaxAttempts: 7, InitialBackoff: 3 * time.Millisecond, MaxBackoff: 100 * time.Millisecond, Multiplier: 3, Jitter: jitter}
		})
		f.publish("seven")
		f.bind("mail", normal)
		for i, base := range []int64{3, 9, 27, 81, 100, 100, 0} {
			claim := f.pull("mail", normal)
			if claim.Delivery.Attempt != uint32(i+1) || claim.Delivery.PushDeadline != 0 {
				t.Fatal("invalid Pull reservation")
			}
			req := &pb.NackRequest{Receipt: claim.Receipt, ReasonCode: pb.Reason_REASON_RETRY_REQUESTED}
			result, err := f.b.Nack(f.ctx, "mail-worker", req)
			if err != nil {
				t.Fatal(err)
			}
			f.restart()
			saved, err := f.b.Nack(f.ctx, "mail-worker", req)
			if err != nil || !proto.Equal(saved, result) {
				t.Fatalf("changed retry on replay %v %v", saved, err)
			}
			if base == 0 {
				if result.Disposition != held || result.RetryAt != 0 || result.DeadLetterId == "" {
					t.Fatalf("last failure = %v", result)
				}
				continue
			}
			delay := result.RetryAt - f.db.now
			if result.Disposition != waiting || delay > base || delay < (base+1)/2 || !jitter && delay != base {
				t.Fatalf("base %d yielded %d", base, delay)
			}
			f.db.now = result.RetryAt - 1
			f.noReservation()
			f.db.now++
		}
	}
}

func (f *fixture) publishUntil(id string, ttl int64) string {
	f.t.Helper()
	req := message(id)
	req.Message.ExpiresAt = ttl
	pub, err := f.b.Publish(f.ctx, "publisher", req)
	if err != nil {
		f.t.Fatal(err)
	}
	return pub.PublicationId
}

func TestTTLPriorityAtReadyRetryAndLastAttempt(t *testing.T) {
	for _, state := range []pb.State{ready, waiting, active} {
		t.Run(state.String(), func(t *testing.T) {
			f := policyFixture(t, func(s *Subscription) {
				if state == active {
					s.Retry = DefaultRetryPolicy()
					s.Retry.MaxAttempts = 1
				}
			})
			ttl := f.db.now + 500
			id := f.publishUntil("lifetime", ttl)
			f.bind("mail", normal)
			if state != ready {
				p := f.pull("mail", normal)
				if p.Delivery.Deadline != ttl {
					t.Fatalf("deadline = %d", p.Delivery.Deadline)
				}
				if state == waiting {
					result, err := f.b.Nack(f.ctx, "mail-worker", &pb.NackRequest{Receipt: p.Receipt, ReasonCode: pb.Reason_REASON_INVALID_DATA})
					if err != nil || result.Disposition != waiting || result.RetryAt != ttl {
						t.Fatalf("clipped retry = %v, %v", result, err)
					}
				}
			}
			f.restart()
			f.db.now = ttl
			f.b.sweep(f.ctx)
			f.b.sweep(f.ctx)
			f.noReservation()
			rows := f.history(id)
			want := map[pb.State]int{ready: 1, active: 2, waiting: 3}[state]
			if len(rows) != want {
				t.Fatalf("history = %v", rows)
			}
			last := rows[len(rows)-1]
			if last.Outcome != ttlExpired || last.ReasonCode != pb.Reason_REASON_TTL_EXPIRED || last.FinishedAt != ttl || last.SettledNext != 1 || last.DeadLetterId != "" {
				t.Fatalf("expiration = %v", last)
			}
			for _, prefix := range []string{"body/", "ttl/", "lease/", "retry/", "dead/"} {
				if rows, _ := f.db.Scan(f.ctx, prefix, "", 1); len(rows) != 0 {
					t.Fatalf("leaked %s", prefix)
				}
			}
			f.cleanup(normal)
			f.db.now += retention
			f.b.sweep(f.ctx)
			if _, err := f.b.GetEvent(f.ctx, "publisher", eventByID(id)); !errors.Is(err, ErrMissing) {
				t.Fatalf("retained expired history %v", err)
			}
		})
	}
}

func TestDeadLetterKeepsPayloadAfterTTL(t *testing.T) {
	for _, before := range []bool{false, true} {
		f := newFixture(t)
		ttl := f.db.now + 60000
		id := f.publishUntil("held", ttl)
		dl := f.deadLetter(normal)
		req := redriveRequest(dl)
		if before {
			if _, err := f.b.Redrive(f.ctx, "mail-operator", req); err != nil {
				t.Fatal(err)
			}
		}
		f.db.now = ttl
		f.b.sweep(f.ctx)
		_, err := f.b.Redrive(f.ctx, "mail-operator", req)
		if before {
			if err != nil {
				t.Fatal(err)
			}
			f.bind("mail", redrive)
			f.b.sweep(f.ctx)
			rows := f.history(id)
			if last := rows[len(rows)-1]; last.Outcome != ttlExpired || last.Lane != redrive || last.Attempt != 0 {
				t.Fatalf("redrive = %v", last)
			}
			f.cleanup(redrive)
			continue
		}
		if !errors.Is(err, ErrStale) {
			t.Fatalf("redrive at expiry: %v", err)
		}
		f.db.now--
		if _, err = f.b.Redrive(f.ctx, "mail-operator", req); !errors.Is(err, ErrStale) {
			t.Fatal("clock rollback revived dead letter")
		}
		got, err := f.b.GetDeadLetter(f.ctx, "mail-operator", &pb.GetDeadLetterRequest{DeadLetterId: dl.DeadLetterId, IncludePayload: true})
		if err != nil || got.GetMessage().GetExpiresAt() != ttl {
			t.Fatalf("held = %v %v", got, err)
		}
		if _, err = f.b.Discard(f.ctx, "mail-operator", discardRequest(dl)); err != nil {
			t.Fatal(err)
		}
	}
}

type timedSender struct{ send func([]byte) }

func (s timedSender) Send(_ context.Context, body []byte, _ *uint64) (int, uint64, error) {
	s.send(body)
	return 204, 0, nil
}

func TestPushDeadlineEquality(t *testing.T) {
	for _, skew := range []int64{-1, 0} {
		var f *fixture
		f = policyFixture(t, func(s *Subscription) {
			s.PullClientURI = ""
			s.PushTimeout = 1250 * time.Millisecond
			s.Push = timedSender{func(body []byte) {
				var d pb.Delivery
				if err := protojson.Unmarshal(body, &d); err != nil || d.PushDeadline != f.db.now+1250 || d.PushDeadline >= d.Deadline {
					t.Fatalf("Push deadline = %v, %v", &d, err)
				}
				f.db.now = d.PushDeadline + skew
			}}
		})
		id := f.publish("deadline").PublicationId
		f.bind("mail", normal)
		r := f.b.routes["mail"]
		res, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", nil)
		if err != nil || res == nil {
			t.Fatalf("reserve %v", err)
		}
		if _, err = f.b.send(f.ctx, r, res); err != nil {
			t.Fatal(err)
		}
		h := f.history(id)[1]
		if skew < 0 && h.Outcome != acknowledged || skew == 0 && (h.Outcome != waiting || h.ReasonCode != pb.Reason_REASON_TRANSPORT_UNKNOWN) {
			t.Fatalf("late disposition = %v", h)
		}
	}
}

func TestPushResponseClockSurvivesRollback(t *testing.T) {
	var f *fixture
	f = policyFixture(t, func(s *Subscription) {
		s.PullClientURI = ""
		s.Retry = DefaultRetryPolicy()
		s.Retry.MaxAttempts = 1
		s.Push = timedSender{func(body []byte) {
			var d pb.Delivery
			if err := protojson.Unmarshal(body, &d); err != nil {
				t.Fatal(err)
			}
			// Observe HTTP 204 at TTL, then roll back before the guarded close.
			f.b.now = func() int64 { f.b.now = func() int64 { return f.db.now }; return d.PushDeadline }
		}}
	})
	ttl := f.db.now + 1500
	id := f.publishUntil("late", ttl)
	f.bind("mail", normal)
	r := f.b.routes["mail"]
	claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", nil)
	if err != nil || claim == nil {
		t.Fatalf("reserve %v", err)
	}
	if _, err = f.b.send(f.ctx, r, claim); !errors.Is(err, ErrStale) {
		t.Fatalf("late outcome = %v", err)
	}
	f.db.now = ttl
	f.b.sweep(f.ctx)
	if rows := f.history(id); len(rows) != 2 || rows[1].Outcome != ttlExpired {
		t.Fatalf("expiry = %v", rows)
	}
}
