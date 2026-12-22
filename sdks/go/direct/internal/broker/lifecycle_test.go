package broker

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func (f *fixture) noReservation() {
	f.t.Helper()
	if claim, _, err := f.b.reserve(f.ctx, f.b.routes["mail"], normal, 1, "competitor", nil); err != nil || claim != nil {
		f.t.Fatalf("unexpected reservation: %v, %v", claim, err)
	}
}

func TestPullReservationOwnershipAndLostReply(t *testing.T) {
	f := newFixture(t)
	p := f.publish("one")
	f.bind("mail", normal)
	req := &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "consumer"}
	if _, err := f.b.Pull(f.ctx, "mail-reader", req); !errors.Is(err, ErrDenied) {
		t.Fatalf("read-only Pull = %v", err)
	}
	f.db.fail = storage.ErrUnknown
	if got, err := f.b.Pull(f.ctx, "mail-worker", req); !errors.Is(err, storage.ErrUnknown) || got != nil {
		t.Fatalf("unconfirmed reservation became dispatchable: %v, %v", got, err)
	}
	f.db.loseReply = true
	got := f.pull("mail", normal)
	if got.Delivery.Attempt != 1 || got.Delivery.Deadline != f.db.now+30000 {
		t.Fatalf("reservation = %v", got.Delivery)
	}
	f.restart()
	f.bind("mail", normal)
	f.noReservation()
	for _, mutate := range []func(*pb.Receipt){
		func(r *pb.Receipt) { r.AckToken[0] ^= 1 },
		func(r *pb.Receipt) { r.Consumer = "competitor" },
		func(r *pb.Receipt) { r.Cycle++ },
		func(r *pb.Receipt) { r.Partition = 0 },
		func(r *pb.Receipt) { r.Lane = redrive },
		func(r *pb.Receipt) { r.DeliveryId = "other" },
	} {
		bad := proto.CloneOf(got.Receipt)
		mutate(bad)
		if _, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: bad}); !errors.Is(err, ErrStale) {
			t.Fatalf("wrong receipt = %v", err)
		}
	}
	if _, err := f.b.Nack(f.ctx, "mail-worker", &pb.NackRequest{Receipt: got.Receipt, ReasonCode: pb.Reason_REASON_LEASE_EXPIRED}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("forged expiry = %v", err)
	}
	f.db.fail = storage.ErrFull
	ack := &pb.AckRequest{Receipt: got.Receipt}
	if _, err := f.b.Ack(f.ctx, "mail-worker", ack); !errors.Is(err, storage.ErrFull) {
		t.Fatalf("full store = %v", err)
	}
	f.noReservation()
	f.db.loseReply = true
	if _, err := f.b.Ack(f.ctx, "mail-worker", ack); err != nil && !errors.Is(err, storage.ErrUnknown) {
		t.Fatal(err)
	}
	f.db.now = got.Delivery.Deadline + 1
	f.restart()
	if _, err := f.b.Ack(f.ctx, "mail-reader", ack); !errors.Is(err, ErrDenied) {
		t.Fatalf("unauthorized replay = %v", err)
	}
	if again := f.ack(got.Receipt); again.SettledNext != 1 {
		t.Fatalf("saved result = %v", again)
	}
	if _, err := f.b.Nack(f.ctx, "mail-worker", &pb.NackRequest{Receipt: got.Receipt, ReasonCode: pb.Reason_REASON_INVALID_DATA}); !errors.Is(err, ErrStale) {
		t.Fatalf("conflicting decision = %v", err)
	}
	if rows := f.history(p.PublicationId); len(rows) != 2 || rows[0].Outcome != active || rows[1].Outcome != acknowledged {
		t.Fatalf("history = %v", rows)
	}
	if _, ok := f.db.rows[bodyKey(p.PublicationId, "mail")]; ok {
		t.Fatal("settled body retained")
	}
}

func TestConcurrentReservationsAndClosure(t *testing.T) {
	f := newFixture(t)
	p := f.publish("one")
	f.bind("mail", normal)
	var wg sync.WaitGroup
	const n = 5
	reservations := make(chan *reservation, n)
	for range n {
		wg.Go(func() {
			got, _, err := f.b.reserve(f.ctx, f.b.routes["mail"], normal, 1, "worker", nil)
			if err != nil {
				t.Error(err)
			}
			if got != nil {
				reservations <- got
			}
		})
	}
	wg.Wait()
	if len(reservations) != 1 {
		t.Fatalf("winning reservations = %d", len(reservations))
	}
	winner := <-reservations
	errs := make(chan error, 2)
	wg.Go(func() {
		_, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: winner.receipt})
		errs <- err
	})
	wg.Go(func() {
		_, err := f.b.Nack(f.ctx, "mail-worker", &pb.NackRequest{Receipt: winner.receipt, ReasonCode: pb.Reason_REASON_RETRY_REQUESTED})
		errs <- err
	})
	wg.Wait()
	a, b := <-errs, <-errs
	if !(a == nil && errors.Is(b, ErrStale) || b == nil && errors.Is(a, ErrStale)) {
		t.Fatalf("Ack vs Nack = %v, %v", a, b)
	}
	if rows := f.history(p.PublicationId); len(rows) != 2 {
		t.Fatalf("history = %v", rows)
	}
}

func TestLeaseExpiryRecoversWithoutPull(t *testing.T) {
	f := newFixture(t)
	p := f.publish("one")
	f.bind("mail", normal)
	for attempt := uint32(1); attempt <= 5; attempt++ {
		got := f.pull("mail", normal)
		if got.Delivery.Attempt != attempt {
			t.Fatalf("attempt = %d", got.Delivery.Attempt)
		}
		f.restart()
		f.db.now = got.Delivery.Deadline - 1
		f.b.sweep(f.ctx)
		f.noReservation()
		f.db.now++
		var wg sync.WaitGroup
		wg.Go(func() { f.b.sweep(f.ctx) })
		wg.Go(func() { f.b.sweep(f.ctx) })
		wg.Go(func() {
			if _, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: got.Receipt}); !errors.Is(err, ErrStale) {
				t.Errorf("late Ack = %v", err)
			}
		})
		wg.Wait()
		rows := f.history(p.PublicationId)
		if len(rows) != int(2*attempt) {
			t.Fatalf("history = %v", rows)
		}
		closed := rows[len(rows)-1]
		if closed.ReasonCode != pb.Reason_REASON_LEASE_EXPIRED || closed.DeliveryId != got.Delivery.DeliveryId || closed.FinishedAt != f.db.now {
			t.Fatalf("expiry = %v", closed)
		}
		if attempt < 5 {
			if closed.Outcome != waiting || closed.RetryAt != f.db.now+1000<<(attempt-1) {
				t.Fatalf("retry = %v", closed)
			}
			f.db.now = closed.RetryAt
		} else if closed.Outcome != held || closed.SettledNext != 1 || closed.DeadLetterId == "" {
			t.Fatalf("fifth expiry = %v", closed)
		}
	}
	f.noReservation()
}

type testSender struct {
	status int
	err    error
	body   []byte
}

func (s *testSender) Send(ctx context.Context, body []byte, _ *uint64) (int, uint64, error) {
	if _, ok := ctx.Deadline(); !ok {
		return 0, 0, errors.New("missing deadline")
	}
	s.body = bytes.Clone(body)
	return s.status, 0, s.err
}

func TestPushOutcomesAndPrivateReservation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		err    error
		want   pb.State
		reason pb.Reason
	}{
		{"accepted", 202, nil, acknowledged, pb.Reason_REASON_UNSPECIFIED},
		{"redirect", 307, errors.New("sensitive endpoint"), waiting, pb.Reason_REASON_HTTP_REJECTED},
		{"timeout", 0, context.DeadlineExceeded, waiting, pb.Reason_REASON_TRANSPORT_UNKNOWN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			sender := &testSender{status: tc.status, err: tc.err}
			// Use a fresh Keyspace for this Push topology.
			f.db.rows = make(map[string]storage.Record)
			sub := &f.topics[0].Subscriptions[0]
			sub.PullClientURI, sub.Push = "", sender
			f.restart()
			p := f.publish("one")
			f.bind("mail", normal)
			if _, err := f.b.Pull(f.ctx, "mail-operator", &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "worker"}); !errors.Is(err, ErrDenied) {
				t.Fatalf("public Push Pull = %v", err)
			}
			r := f.b.routes["mail"]
			claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", nil)
			if err != nil || claim == nil {
				t.Fatalf("reserve = %v, %v", claim, err)
			}
			if _, err := f.b.settle(f.ctx, r, outcome{receipt: claim.receipt, nonce: []byte("wrong")}); !errors.Is(err, ErrStale) {
				t.Fatalf("wrong worker proof = %v", err)
			}
			if _, err := f.b.send(f.ctx, r, claim); err != nil {
				t.Fatal(err)
			}
			var body pb.Delivery
			if err := protojson.Unmarshal(sender.body, &body); err != nil || !proto.Equal(&body, claim.delivery) {
				t.Fatalf("invalid Push body = %v", err)
			}
			rows := f.history(p.PublicationId)
			if len(rows) != 2 || rows[1].Mode != pb.Mode_MODE_PUSH || rows[1].ReasonCode != tc.reason ||
				rows[1].HttpStatus != uint32(tc.status) || rows[1].Outcome != tc.want {
				t.Fatalf("history = %v", rows)
			}
		})
	}
}

func TestSettlementReadsAndSavedReplies(t *testing.T) {
	f := newFixture(t)
	id := f.publish("one").PublicationId
	f.bind("mail", normal)
	first := f.pull("mail", normal)
	observe := &afterRead{Store: f.db}
	f.b.store = observe
	// The shared permit is released under a revision guard on every close.
	checkReads := func(claim *pb.PullResponse) {
		t.Helper()
		want := []string{rowKey(id, "mail"), laneKey(f.b.routes["mail"].lane(normal, 1)),
			flowKey("mail"), dueKey("lease", claim.Delivery.Deadline, ref(id, "mail"))}
		if !slices.Equal(observe.keys, want) {
			t.Fatalf("settlement reads = %v, want %v", observe.keys, want)
		}
	}
	retry := f.failPull(first)
	checkReads(first)
	f.db.now = retry
	next := f.pull("mail", normal)
	// The previous decision remains readable while the next attempt is active.
	if f.failPull(first) != retry {
		t.Fatal("Nack replay changed its deadline")
	}
	f.restart() // the body revision must survive the reserving process
	observe.keys = nil
	f.b.store = observe
	got := f.ack(next.Receipt)
	checkReads(next)
	if _, exists := f.db.rows[bodyKey(id, "mail")]; exists {
		t.Fatal("settled payload retained")
	}
	observe.keys = nil
	if saved := f.ack(next.Receipt); !proto.Equal(saved, got) || len(observe.keys) != 2 {
		t.Fatalf("Ack replay = %v, reads = %v", saved, observe.keys)
	}
}

func TestAckRacingIdenticalClosure(t *testing.T) {
	for _, elapsed := range []int64{0, lease} {
		f := newFixture(t)
		id := f.publish("one").PublicationId
		f.bind("mail", normal)
		rec := f.pull("mail", normal).Receipt
		var winner *pb.AckResponse
		f.b.store = &afterRead{Store: f.db, key: rowKey(id, "mail"), run: func() {
			winner = f.ack(rec)
			f.db.now += elapsed
		}}
		if reply := f.ack(rec); !proto.Equal(reply, winner) || len(f.history(id)) != 2 {
			t.Fatal("racing Ack must return the one saved decision")
		}
	}
}

func TestSettlementGuardsBodyAndSavedDecision(t *testing.T) {
	for _, key := range []string{"payload", "decision"} {
		t.Run(key, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t)
				id := f.publish("one").PublicationId
				f.bind("mail", normal)
				rec := f.pull("mail", normal).Receipt
				target := bodyKey(id, "mail")
				if key == "decision" {
					target = historyPrefix(id, "mail") + "decision/" + rec.DeliveryId
				}
				// Simulate a replacement body or unexpected decision with
				// no corresponding change to the active lifecycle.
				bad := storage.Record{Key: target, Revision: []byte("new"), Value: []byte("unexpected")}
				f.db.rows[target] = bad
				_, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: rec})
				if !errors.Is(err, storage.ErrConflict) || !bytes.Equal(f.db.rows[target].Value, bad.Value) ||
					len(f.history(id)) != 1 {
					t.Fatalf("unconditional settlement of stale %s, err = %v", key, err)
				}
				f.noReservation()
			})
		})
	}
}
