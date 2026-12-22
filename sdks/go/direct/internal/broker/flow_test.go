package broker

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

func flowFixture(t *testing.T, limit uint32, interval time.Duration) *fixture {
	t.Helper()
	f := newFixture(t, "mail", "audit")
	// Reinitialize the empty Keyspace with the policy under test.
	clear(f.db.rows)
	s := &f.topics[0].Subscriptions[0]
	s.MaxInFlight, s.MinInterval = limit, interval
	f.restart()
	return f
}

func (f *fixture) flow() *pb.GetSubscriptionResponse {
	f.t.Helper()
	got, err := f.b.GetSubscription(f.ctx, "mail-reader", &pb.GetSubscriptionRequest{Subscription: "mail"})
	if err != nil {
		f.t.Fatal(err)
	}
	return got
}

func pauseRequest(id string, rev uint64, paused bool) *pb.SetPausedRequest {
	return &pb.SetPausedRequest{Subscription: "mail", Paused: paused, ExpectedRevision: rev, OperationId: id}
}

func (f *fixture) pause(req *pb.SetPausedRequest) *pb.SetPausedResponse {
	f.t.Helper()
	got, err := f.b.SetPaused(f.ctx, "mail-operator", req)
	if err != nil || got.GetSubscription() != req.Subscription || got.Revision != req.ExpectedRevision+1 ||
		got.Paused != req.Paused || got.Actor != "operator" || got.OperationId != req.OperationId {
		f.t.Fatalf("SetPaused = %v, %v", got, err)
	}
	return got
}

func TestFlowControlScopeAndLostReply(t *testing.T) {
	f := flowFixture(t, 3, 1200*time.Millisecond)
	get := &pb.GetSubscriptionRequest{Subscription: "mail"}
	initial := &pb.GetSubscriptionResponse{Subscription: "mail", MaxInFlight: 3, MinIntervalMillis: 1200}
	for _, caller := range []string{"mail-worker", "mail-reader", "mail-limited", "mail-operator", "publisher"} {
		if got, err := f.b.GetSubscription(f.ctx, caller, get); err != nil || !proto.Equal(got, initial) {
			t.Fatalf("%s inspection = %v, %v", caller, got, err)
		}
	}
	for _, caller := range []string{"unknown", "audit-operator", "audit-reader", "audit-worker"} {
		if _, err := f.b.GetSubscription(f.ctx, caller, get); !errors.Is(err, ErrDenied) {
			t.Fatalf("%s inspection = %v", caller, err)
		}
	}
	for _, id := range []string{"", "has space", "非ASCII", strings.Repeat("x", 257)} {
		if _, err := f.b.SetPaused(f.ctx, "mail-operator", pauseRequest(id, 0, true)); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid operation ID = %v", err)
		}
	}
	req := pauseRequest("stop", 0, true)
	f.db.fail = storage.ErrUnknown
	if got, err := f.b.SetPaused(f.ctx, "mail-operator", req); !errors.Is(err, storage.ErrUnknown) || got != nil {
		t.Fatalf("unconfirmed pause = %v, %v", got, err)
	}
	f.db.loseReply = true
	first := f.pause(req)
	if first.RecordedAt != f.db.now {
		t.Fatalf("pause timestamp = %d", first.RecordedAt)
	}
	f.restart()
	f.db.now++
	if got := f.flow(); !got.Paused || got.Revision != 1 {
		t.Fatalf("restart = %v", got)
	}
	for _, caller := range []string{"mail-worker", "mail-reader", "publisher", "audit-operator", "unknown"} {
		if _, err := f.b.SetPaused(f.ctx, caller, req); !errors.Is(err, ErrDenied) {
			t.Fatalf("%s replay = %v", caller, err)
		}
	}
	for _, changed := range []*pb.SetPausedRequest{pauseRequest("stop", 1, true), pauseRequest("stop", 0, false)} {
		if _, err := f.b.SetPaused(f.ctx, "mail-operator", changed); !errors.Is(err, ErrUsed) {
			t.Fatalf("changed request = %v", err)
		}
	}
	if _, err := f.b.SetPaused(f.ctx, "mail-limited", req); !errors.Is(err, ErrUsed) {
		t.Fatalf("changed actor = %v", err)
	}
	if _, err := f.b.SetPaused(f.ctx, "mail-limited", pauseRequest("new", 0, false)); !errors.Is(err, ErrStale) {
		t.Fatalf("stale revision = %v", err)
	}
	resume, err := f.b.SetPaused(f.ctx, "mail-limited", pauseRequest("start", 1, false))
	if err != nil || resume.GetActor() != "limited" || resume.Revision != 2 {
		t.Fatalf("resume = %v, %v", resume, err)
	}
	f.restart()
	if !proto.Equal(first, f.pause(req)) || f.flow().Paused || f.flow().Revision != 2 {
		t.Fatal("old receipt replay changed the current decision")
	}
}

func TestFlowControlAuditWindow(t *testing.T) {
	f := newFixture(t)
	first, second := pauseRequest("1", 0, true), pauseRequest("2", 1, true)
	a, b := f.pause(first), f.pause(second)
	for i := uint64(3); i <= 64; i++ {
		f.pause(pauseRequest(fmt.Sprint(i), i-1, true))
	}
	f.restart()
	if !proto.Equal(a, f.pause(first)) {
		t.Fatal("oldest receipt lost before eviction")
	}
	f.pause(pauseRequest("65", 64, false))
	if _, err := f.b.SetPaused(f.ctx, "mail-operator", first); !errors.Is(err, ErrStale) {
		t.Fatalf("evicted operation = %v", err)
	}
	if !proto.Equal(b, f.pause(second)) || f.flow().Revision != 65 {
		t.Fatal("replay reordered the window or advanced the revision")
	}
}

func TestFlowFirstReservationFencedByConcurrentPause(t *testing.T) {
	f := newFixture(t, "mail", "audit")
	p := f.publish("first")
	f.bind("mail", normal)
	f.bind("audit", normal)
	// Pause on a second replica between reading the absent flow row
	// and committing the first reservation.
	other := f.b
	f.restart()
	stop := pauseRequest("halt", 0, true)
	f.b.store = &afterRead{Store: f.db, key: flowKey("mail"), run: func() {
		if _, err := other.SetPaused(f.ctx, "mail-operator", stop); err != nil {
			t.Fatal(err)
		}
	}}
	f.noReservation()
	if len(f.history(p.PublicationId)) != 0 || !f.flow().Paused || f.flow().InFlight != 0 {
		t.Fatal("a stale reservation consumed a paused attempt")
	}
	f.ack(f.pull("audit", normal).Receipt)
	start := pauseRequest("resume", 1, false)
	f.b.store = &afterRead{Store: f.db, key: flowKey("mail"), run: func() {
		if _, err := other.SetPaused(f.ctx, "mail-operator", start); err != nil {
			t.Fatal(err)
		}
	}}
	f.pause(start) // reconcile two reads that straddled the same operator command
	f.db.loseReply = true
	res := f.pull("mail", normal)
	if res.Delivery.Attempt != 1 || f.flow().InFlight != 1 {
		t.Fatal("unconfirmed reservation recovery counted more than once")
	}
	f.pause(pauseRequest("again", 2, true))
	f.ack(res.Receipt)
	f.ack(res.Receipt)
	if got := f.flow(); !got.Paused || got.InFlight != 0 || got.Revision != 3 {
		t.Fatalf("closure while paused = %v", got)
	}
}

func TestFlowSharedPermitAcrossReplicasAndLanes(t *testing.T) {
	f := flowFixture(t, 1, 0)
	f.publish("redriven")
	dl := f.deadLetter(normal)
	if _, err := f.b.Redrive(f.ctx, "mail-operator", redriveRequest(dl)); err != nil {
		t.Fatal(err)
	}
	f.bind("mail", redrive)
	f.publish("new")
	f.bind("mail", normal)
	other := f.b
	f.restart()
	var wg sync.WaitGroup
	winners := make(chan *reservation, 2)
	for lane, b := range map[pb.Lane]*Broker{normal: other, redrive: f.b} {
		wg.Go(func() {
			claim, _, err := b.reserve(f.ctx, b.routes["mail"], lane, 1, "consumer", nil)
			if err != nil {
				t.Error(err)
			}
			if claim != nil {
				winners <- claim
			}
		})
	}
	wg.Wait()
	if len(winners) != 1 || f.flow().InFlight != 1 {
		t.Fatalf("winning reservations = %d, status = %v", len(winners), f.flow())
	}
	win := <-winners
	f.restart()
	f.db.fail = storage.ErrFull
	if _, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: win.receipt}); !errors.Is(err, storage.ErrFull) || f.flow().InFlight != 1 {
		t.Fatalf("failed settlement leaked a permit: %v", err)
	}
	f.ack(win.receipt)
	lane := normal
	if win.receipt.Lane == normal {
		lane = redrive
	}
	otherAttempt := f.pull("mail", lane)
	f.ack(win.receipt)
	if f.flow().InFlight != 1 {
		t.Fatal("replayed closure released a different permit")
	}
	f.pause(pauseRequest("stop", 0, true))
	extension := &pb.ExtendLeaseRequest{Receipt: otherAttempt.Receipt, Deadline: otherAttempt.Delivery.Deadline + 1000}
	if _, err := f.b.ExtendLease(f.ctx, "mail-worker", extension); err != nil {
		t.Fatal(err)
	}
	f.db.now = otherAttempt.Delivery.Deadline
	f.b.sweep(f.ctx)
	if f.flow().InFlight != 1 {
		t.Fatal("extension while paused lost the active permit")
	}
	f.db.now = extension.Deadline
	f.b.sweep(f.ctx)
	f.b.sweep(f.ctx)
	if got := f.flow(); got.InFlight != 0 || !got.Paused {
		t.Fatalf("lease expiry while paused = %v", got)
	}
}

// The fixture normally relays to partition 1. Model the second publication
// as the independent first frame of partition 0 instead.
func (f *fixture) bindSecondPartition() {
	f.t.Helper()
	frame := f.db.logs["jobs"][1]
	frame.Offset = 0
	if done, err := f.b.bind(f.ctx, f.b.routes["mail"].lane(normal, 0), frame); err != nil || done {
		f.t.Fatalf("bind partition zero = %v, %v", done, err)
	}
}

func TestFlowSpacingAcrossPartitionsAndClockRollback(t *testing.T) {
	f := flowFixture(t, 0, 300*time.Millisecond)
	f.publish("left")
	f.bind("mail", normal)
	f.publish("right")
	f.bindSecondPartition()
	first := f.pull("mail", normal)
	due := f.db.now + 300
	f.restart()
	r := f.b.routes["mail"]
	for _, now := range []int64{due - 500, due - 1} {
		f.db.now = now
		got, wait, err := f.b.reserve(f.ctx, r, normal, 0, "second", nil)
		if got != nil || err != nil || wait != time.Duration(min(due-now, 300))*time.Millisecond {
			t.Fatalf("early claim = %v, %v, %v", got, wait, err)
		}
	}
	f.db.now = due
	next, _, err := f.b.reserve(f.ctx, r, normal, 0, "second", nil)
	if err != nil || next == nil || next.delivery.Attempt != 1 {
		t.Fatalf("boundary claim = %v, %v", next, err)
	}
	for _, rec := range []*pb.Receipt{first.Receipt, next.receipt} {
		if _, err := f.b.Nack(f.ctx, "mail-worker", &pb.NackRequest{Receipt: rec, ReasonCode: pb.Reason_REASON_RETRY_REQUESTED}); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.flow(); got.InFlight != 0 || got.NextAllowedAt != due+300 {
		t.Fatalf("rate reset at settlement = %v", got)
	}
	f.db.now = due + 10000
	f.pull("mail", normal)
	if got, wait, err := f.b.reserve(f.ctx, r, normal, 0, "second", nil); err != nil || got != nil || wait != 300*time.Millisecond {
		t.Fatalf("burst after idle = %v, %v, %v", got, wait, err)
	}
}

func TestFlowPausedPushAndActiveTTL(t *testing.T) {
	f := newFixture(t)
	clear(f.db.rows)
	sub := &f.topics[0].Subscriptions[0]
	sub.PullClientURI, sub.Push = "", &testSender{status: 204}
	f.restart()
	req := message("push")
	req.Message.ExpiresAt = f.db.now + 100
	if _, err := f.b.Publish(f.ctx, "publisher", req); err != nil {
		t.Fatal(err)
	}
	frame := f.bind("mail", normal)
	f.pause(pauseRequest("stop", 0, true))
	r := f.b.routes["mail"]
	if got, _, err := f.b.reserve(f.ctx, r, normal, 1, "sender", &frame); err != nil || got != nil {
		t.Fatalf("paused Push = %v, %v", got, err)
	}
	f.pause(pauseRequest("start", 1, false))
	got, _, err := f.b.reserve(f.ctx, r, normal, 1, "sender", &frame)
	if err != nil || got == nil || f.flow().InFlight != 1 {
		t.Fatalf("resumed Push = %v, %v", got, err)
	}
	f.pause(pauseRequest("hold", 2, true))
	f.db.now = req.Message.ExpiresAt
	f.restart()
	f.b.sweep(f.ctx)
	if status := f.flow(); status.InFlight != 0 || !status.Paused {
		t.Fatalf("active TTL expiry = %v", status)
	}
}

func TestFlowExpiredAtWatermarkWhilePaused(t *testing.T) {
	f := flowFixture(t, 1, time.Second)
	f.publish("first")
	f.bind("mail", normal)
	req := message("expires")
	req.Message.ExpiresAt = f.db.now + 1000
	p, err := f.b.Publish(f.ctx, "publisher", req)
	if err != nil {
		t.Fatal(err)
	}
	f.bindSecondPartition()
	f.db.now += 1000
	f.pull("mail", normal)
	f.pause(pauseRequest("pause", 0, true))
	f.db.now -= 1000
	if claim, _, err := f.b.reserve(f.ctx, f.b.routes["mail"], normal, 0, "late", nil); err != nil || claim != nil {
		t.Fatalf("expired reservation = %v, %v", claim, err)
	}
	if rows := f.history(p.PublicationId); len(rows) != 1 || rows[0].Outcome != ttlExpired || rows[0].Attempt != 0 {
		t.Fatalf("expired while paused = %v", rows)
	}
	if got := f.flow(); got.InFlight != 1 || got.NextAllowedAt != req.Message.ExpiresAt+1000 {
		t.Fatalf("expiry changed another active permit = %v", got)
	}
}

func TestFlowOverflowAndCorruption(t *testing.T) {
	f := flowFixture(t, 1, time.Millisecond)
	r := f.b.routes["mail"]
	tx := f.b.transaction(f.ctx)
	if _, _, err := reserveFlow(tx, r, math.MaxInt64, 0); !errors.Is(err, errInvariant) || len(tx.change.Writes) != 0 {
		t.Fatalf("overflow = %v", err)
	}
	if err := releaseFlow(tx, r); !errors.Is(err, storage.ErrConflict) || len(tx.change.Writes) != 0 {
		t.Fatalf("missing permit = %v", err)
	}
	for _, broken := range []string{"null", `{"Clock":1,"NextAllowed":2,"InFlight":2}`, `{"Clock":1,"NextAllowed":1}`} {
		f.db.rows[flowKey("mail")] = storage.Record{Value: []byte(broken), Revision: []byte{1}}
		if _, err := f.b.GetSubscription(f.ctx, "mail-reader", &pb.GetSubscriptionRequest{Subscription: "mail"}); !errors.Is(err, errInvariant) {
			t.Fatalf("corrupt flow %s = %v", broken, err)
		}
	}
}

func TestControlReceiptClockFloor(t *testing.T) {
	f := flowFixture(t, 1, time.Second)
	f.publish("control-clock")
	f.bind("mail", normal)
	p := f.pull("mail", normal)
	next := f.flow().NextAllowedAt
	started := f.db.now
	f.db.now -= 100
	first := f.pause(pauseRequest("stop", 0, true))
	f.db.now -= 100
	second := f.pause(pauseRequest("start", 1, false))
	if first.RecordedAt != started || second.RecordedAt != started || f.flow().NextAllowedAt != next {
		t.Fatalf("control clocks = %d, %d", first.RecordedAt, second.RecordedAt)
	}
	f.ack(p.Receipt)
}

// Reserve a redrive after the first normal failure, then restart with
// the lifecycle clock behind the shared reservation clock.
func retryAfterRollback(t *testing.T, ttl, shared int64, paused bool) (*fixture, *lifecycle, time.Duration) {
	t.Helper()
	f := newFixture(t)
	f.publish("prior")
	dl := f.deadLetter(normal)
	if _, err := f.b.Redrive(f.ctx, "mail-operator", redriveRequest(dl)); err != nil {
		t.Fatal(err)
	}
	f.bind("mail", redrive)
	t0 := f.db.now
	id := f.publishUntil("clipped", t0+ttl)
	f.bind("mail", normal)
	due := f.failPull(f.pull("mail", normal))
	if due != t0+min(ttl, 1000) {
		t.Fatal("missing clipped retry")
	}
	f.db.now = t0 + shared
	f.pull("mail", redrive)
	if paused {
		f.pause(pauseRequest("paused", 0, true))
	}
	f.db.now = t0
	f.restart()
	flow, err := flowFor(f.b.transaction(f.ctx), f.b.routes["mail"])
	if err != nil {
		t.Fatal(err)
	}
	claim, delay, err := f.b.reserve(f.ctx, f.b.routes["mail"], normal, 1, "next", nil)
	if claim != nil || err != nil || flow.Clock != t0+shared || flow.Paused != paused {
		t.Fatal(claim, err, flow)
	}
	x, err := f.b.visible(f.ctx, id, "mail")
	if err != nil {
		t.Fatal(err)
	}
	return f, x, delay
}

func TestFlowClippedRetryAtWatermarkWhilePaused(t *testing.T) {
	f, x, delay := retryAfterRollback(t, 500, 500, true)
	if x.State != ttlExpired || x.Attempt != 1 || x.Due != 0 || delay != 0 {
		t.Fatalf("clipped retry should settle without waiting: %v, wait %v", x, delay)
	}
	h := f.history(x.ID)
	if len(h) != 3 || h[2].Outcome != ttlExpired || h[2].SettledNext != x.Offset+1 ||
		h[2].FinishedAt != x.TTL || h[2].DeliveryId != "" || f.flow().InFlight != 1 {
		t.Fatalf("expiry disturbed active redrive or cursor: %v", h)
	}
}

func TestFlowReservationClockCannotAdvanceRetry(t *testing.T) {
	f, x, delay := retryAfterRollback(t, 2000, 1500, false)
	if x.State != waiting || x.Attempt != 1 || x.Due != f.db.now+1000 || delay != time.Second || f.flow().InFlight != 1 {
		t.Fatalf("early retry after rollback: %v, wait %v", x, delay)
	}
}

// Two replicas contend for one durable four-permit window, with no
// process-local semaphore to hide a conflict at the transaction boundary.
func TestScaleFlowContention(t *testing.T) {
	f := flowFixture(t, 4, 0)
	a := f.b
	f.restart()
	ready := make(chan struct{})
	var group sync.WaitGroup
	wins := make(chan bool, 16)
	for i := range cap(wins) {
		b := []*Broker{a, f.b}[i%2]
		group.Go(func() {
			<-ready
			var reserved int64
			if err := b.update(f.ctx, func(tx *transaction) error {
				var err error
				reserved, _, err = reserveFlow(tx, b.routes["mail"], f.db.now, 0)
				return err
			}); err != nil {
				t.Error(err)
				return
			}
			if reserved != 0 {
				wins <- true
			}
		})
	}
	close(ready)
	group.Wait()
	if len(wins) != 4 || f.flow().InFlight != 4 {
		t.Fatalf("wins=%d flow=%v", len(wins), f.flow())
	}
}
