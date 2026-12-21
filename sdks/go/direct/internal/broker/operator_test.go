package broker

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

func (f *fixture) cleanup(lane pb.Lane) {
	f.t.Helper()
	scope := f.b.routes["mail"].lane(lane, 1)
	ctx, cancel := context.WithTimeout(f.ctx, time.Second)
	defer cancel()
	if err := f.b.process(ctx, scope, "native"); err != nil {
		f.t.Fatal(err)
	}
}

// Reject five attempts and verify each retry boundary, including replay of
// an identical Nack. Cleanup is separate from the durable final decision.
func (f *fixture) deadLetter(lane pb.Lane) *pb.DeadLetter {
	f.t.Helper()
	frame := f.bind("mail", lane)
	var previous *pb.Receipt
	for attempt := uint32(1); attempt <= 5; attempt++ {
		p := f.pull("mail", lane)
		if p.Delivery.Attempt != attempt || p.Receipt.DeliveryId == previous.GetDeliveryId() || bytes.Equal(p.Receipt.AckToken, previous.GetAckToken()) {
			f.t.Fatalf("invalid attempt %v", p.Delivery)
		}
		previous = p.Receipt
		reject := &pb.NackRequest{Receipt: p.Receipt, ReasonCode: pb.Reason_REASON_INVALID_DATA}
		resp, err := f.b.Nack(f.ctx, "mail-worker", reject)
		if err != nil {
			f.t.Fatal(err)
		}
		replay, err := f.b.Nack(f.ctx, "mail-worker", reject)
		if err != nil || !proto.Equal(resp, replay) {
			f.t.Fatalf("saved Nack = %v, %v", replay, err)
		}
		if attempt < 5 {
			if resp.Disposition != waiting || resp.SettledNext != frame.Offset || resp.RetryAt != f.db.now+1000<<(attempt-1) {
				f.t.Fatalf("retry decision = %v", resp)
			}
			f.db.now = resp.RetryAt - 1
			r, _, err := f.b.reserve(f.ctx, f.b.routes["mail"], lane, 1, "early", nil)
			if err != nil || r != nil {
				f.t.Fatalf("early reservation = %v, %v", r, err)
			}
			f.db.now++
			continue
		}
		if resp.Disposition != held || resp.SettledNext != frame.Offset+1 || resp.RetryAt != 0 || resp.DeadLetterId == "" {
			f.t.Fatalf("dead-letter decision = %v", resp)
		}
		got, err := f.b.GetDeadLetter(f.ctx, "mail-operator", &pb.GetDeadLetterRequest{DeadLetterId: resp.DeadLetterId, IncludePayload: true})
		if err != nil || !proto.Equal(got.GetMessage(), p.Delivery.Message) || got.GetDeadLetter().GetState() != held ||
			got.DeadLetter.PublicationId != p.Delivery.PublicationId || got.DeadLetter.DeliveryId != p.Delivery.DeliveryId {
			f.t.Fatalf("GetDeadLetter = %v, %v", got, err)
		}
		f.cleanup(lane)
		return got.DeadLetter
	}
	panic("unreachable")
}

func redriveRequest(dl *pb.DeadLetter) *pb.RedriveRequest {
	return &pb.RedriveRequest{DeadLetterId: dl.DeadLetterId, ExpectedRevision: dl.Revision, OperationId: "redrive-op", ReasonCode: pb.Reason_REASON_REMEDIATED}
}

func discardRequest(dl *pb.DeadLetter) *pb.DiscardRequest {
	return &pb.DiscardRequest{DeadLetterId: dl.DeadLetterId, ExpectedRevision: dl.Revision, OperationId: "discard-op", ReasonCode: pb.Reason_REASON_OBSOLETE}
}

func TestRedriveIsolatedFromOtherGroupsAndNewCycles(t *testing.T) {
	f := newFixture(t, "mail", "audit")
	p := f.publish("one")
	f.bind("audit", normal)
	f.ack(f.pull("audit", normal).Receipt)
	dl := f.deadLetter(normal)
	if dl.Cycle != 0 || dl.Revision != 10 || dl.PublicationId != p.PublicationId {
		t.Fatalf("DLQ = %v", dl)
	}
	for _, caller := range []string{"publisher", "audit-operator", "mail-reader", "mail-limited"} {
		if _, err := f.b.GetDeadLetter(f.ctx, caller, &pb.GetDeadLetterRequest{DeadLetterId: dl.DeadLetterId, IncludePayload: true}); !errors.Is(err, ErrDenied) {
			t.Fatalf("payload read = %v", err)
		}
	}
	stale := redriveRequest(dl)
	stale.ExpectedRevision--
	if _, err := f.b.Redrive(f.ctx, "mail-operator", stale); !errors.Is(err, ErrStale) {
		t.Fatalf("stale command = %v", err)
	}
	f.db.now += retention
	f.b.sweep(f.ctx)
	req := redriveRequest(dl)
	f.db.loseReply = true
	if _, err := f.b.Redrive(f.ctx, "mail-operator", req); err != nil && !errors.Is(err, storage.ErrUnknown) {
		t.Fatal(err)
	}
	f.restart()
	again, err := f.b.Redrive(f.ctx, "mail-operator", req)
	if err != nil || again.GetCycle() != 1 || again.Action.Actor != "operator" || again.Action.Outcome != queued ||
		again.Action.Revision != dl.Revision+1 || len(f.db.logs["retry-mail"]) != 1 || len(f.db.logs["jobs"]) != 1 || len(f.db.logs["retry-audit"]) != 0 {
		t.Fatalf("redrive = %v, %v", again, err)
	}
	changed := proto.CloneOf(req)
	changed.ReasonCode = pb.Reason_REASON_RETRY_APPROVED
	if _, err := f.b.Redrive(f.ctx, "mail-operator", changed); !errors.Is(err, ErrUsed) {
		t.Fatalf("changed action = %v", err)
	}
	if _, err := f.b.Redrive(f.ctx, "mail-limited", req); !errors.Is(err, ErrUsed) {
		t.Fatalf("changed actor = %v", err)
	}
	frame := f.db.logs["retry-mail"][0]
	if bytes.Equal(frame.ID, dl.Origin.EventId) {
		t.Fatal("reused original event identity")
	}
	lookup := &pb.GetEventRequest{Lookup: &pb.GetEventRequest_OriginalEventId{OriginalEventId: frame.ID}}
	if _, err := f.b.GetEvent(f.ctx, "publisher", lookup); !errors.Is(err, ErrMissing) {
		t.Fatalf("private lookup = %v", err)
	}
	next := f.deadLetter(redrive)
	if next.Cycle != 1 || !proto.Equal(next.Origin, dl.Origin) || next.DeadLetterId == dl.DeadLetterId || next.Revision != 22 {
		t.Fatalf("second cycle = %v", next)
	}
	if _, err := f.b.Discard(f.ctx, "mail-operator", discardRequest(dl)); !errors.Is(err, ErrStale) {
		t.Fatalf("old action = %v", err)
	}
	rows := f.history(p.PublicationId)
	if len(rows) != 22 || rows[11].Outcome != ready || rows[12].Attempt != 1 || rows[12].Lane != redrive || !bytes.Equal(rows[12].TransportEventId, frame.ID) {
		t.Fatalf("cycle history = %v", rows)
	}
}

func TestDeadLetterPaginationAndDiscard(t *testing.T) {
	f := newFixture(t)
	f.publish("one")
	f.publish("two")
	first := f.deadLetter(normal)
	second := f.deadLetter(normal)
	req := &pb.ListDeadLettersRequest{Subscription: "mail", PageSize: 1}
	if _, err := f.b.ListDeadLetters(f.ctx, "mail-reader", req); !errors.Is(err, ErrDenied) {
		t.Fatalf("list = %v", err)
	}
	page, err := f.b.ListDeadLetters(f.ctx, "mail-operator", req)
	if err != nil || len(page.DeadLetters) != 1 || page.NextPageToken == "" || !proto.Equal(page.DeadLetters[0], first) {
		t.Fatalf("first page = %v, %v", page, err)
	}
	req.PageToken = page.NextPageToken
	if _, err := f.b.ListDeadLetters(f.ctx, "mail-limited", req); !errors.Is(err, ErrStale) {
		t.Fatalf("changed actor page = %v", err)
	}
	discard := discardRequest(first)
	if _, err := f.b.Discard(f.ctx, "mail-limited", discard); !errors.Is(err, ErrDenied) {
		t.Fatalf("unauthorized Discard = %v", err)
	}
	resp, err := f.b.Discard(f.ctx, "mail-operator", discard)
	if err != nil || resp.Action.Outcome != discarded || resp.Action.Actor != "operator" {
		t.Fatalf("Discard = %v, %v", resp, err)
	}
	f.restart()
	replay, err := f.b.Discard(f.ctx, "mail-operator", discard)
	if err != nil || !proto.Equal(resp, replay) {
		t.Fatalf("saved Discard = %v, %v", replay, err)
	}
	if _, ok := f.db.rows[bodyKey(first.PublicationId, "mail")]; ok {
		t.Fatal("discard retained private body")
	}
	page, err = f.b.ListDeadLetters(f.ctx, "mail-operator", req)
	if err != nil || len(page.DeadLetters) != 1 || page.NextPageToken != "" || !proto.Equal(page.DeadLetters[0], second) {
		t.Fatalf("second page = %v, %v", page, err)
	}
	f.db.now += retention
	if _, err := f.b.Discard(f.ctx, "mail-operator", discard); !errors.Is(err, ErrMissing) {
		t.Fatalf("expired action = %v", err)
	}
	f.b.sweep(f.ctx)
	if _, err := f.b.GetDeadLetter(f.ctx, "mail-operator", &pb.GetDeadLetterRequest{DeadLetterId: second.DeadLetterId, IncludePayload: true}); err != nil {
		t.Fatalf("open DLQ entry expired: %v", err)
	}
}

func TestRedriveAndDiscardRace(t *testing.T) {
	f := newFixture(t)
	f.publish("one")
	dl := f.deadLetter(normal)
	var wg sync.WaitGroup
	var re, de error
	wg.Go(func() { _, re = f.b.Redrive(f.ctx, "mail-operator", redriveRequest(dl)) })
	wg.Go(func() { _, de = f.b.Discard(f.ctx, "mail-operator", discardRequest(dl)) })
	wg.Wait()
	if !(re == nil && errors.Is(de, ErrStale) || de == nil && errors.Is(re, ErrStale)) {
		t.Fatalf("Redrive vs Discard = %v, %v", re, de)
	}
	if (re == nil) != (len(f.db.logs["retry-mail"]) == 1) || len(f.history(dl.PublicationId)) != 11 {
		t.Fatal("race duplicated or lost an operator decision")
	}
}
