package broker

import (
	"errors"
	"testing"

	pb "github.com/anaregdesign/flare/pb/flare/v1"
	"google.golang.org/protobuf/proto"
)

func TestHistoryPaginationAndExpiry(t *testing.T) {
	f := newFixture(t)
	p := f.publish("one")
	early, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", &pb.ListDeliveryHistoryRequest{PublicationId: p.PublicationId, Subscription: "mail"})
	if err != nil || len(early.Records) != 0 || early.NextPageToken != "" {
		t.Fatalf("history before relay = %v, %v", early, err)
	}
	f.bind("mail", normal)
	first := f.pull("mail", normal)
	retry, err := f.b.Nack(f.ctx, "mail-worker", &pb.NackRequest{Receipt: first.Receipt, ReasonCode: pb.Reason_REASON_RETRY_REQUESTED})
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.ListDeliveryHistoryRequest{PublicationId: p.PublicationId, Subscription: "mail", PageSize: 1}
	page, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
	if err != nil || len(page.Records) != 1 || page.Records[0].Revision != 1 || page.NextPageToken == "" {
		t.Fatalf("first page = %v, %v", page, err)
	}
	req.PageToken = page.NextPageToken
	tampered := proto.CloneOf(req)
	tampered.PageToken = "x" + tampered.PageToken
	if _, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", tampered); !errors.Is(err, ErrStale) {
		t.Fatalf("modified token = %v", err)
	}
	other := proto.CloneOf(req)
	other.PublicationId = "other"
	if _, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", other); !errors.Is(err, ErrStale) {
		t.Fatalf("different query = %v", err)
	}
	if _, err := f.b.ListDeliveryHistory(f.ctx, "publisher", req); !errors.Is(err, ErrStale) {
		t.Fatalf("different caller = %v", err)
	}
	f.db.now = retry.RetryAt
	final := f.pull("mail", normal)
	f.ack(final.Receipt)
	f.restart()
	page, err = f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
	if err != nil || len(page.Records) != 1 || page.Records[0].Revision != 2 || page.NextPageToken != "" {
		t.Fatalf("page escaped initial history cut = %v, %v", page, err)
	}
	f.db.now += 2592000000 - 1
	if rows := f.history(p.PublicationId); len(rows) != 4 {
		t.Fatalf("history just before expiry = %v", rows)
	}
	f.ack(final.Receipt)
	f.db.now++
	// Logical expiry applies even before physical collection, and the
	// tombstone survives rollback of the service clock.
	if _, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req); !errors.Is(err, ErrStale) {
		t.Fatalf("expired continuation = %v", err)
	}
	f.db.now -= 1000
	if _, err := f.b.GetEvent(f.ctx, "publisher", eventByID(p.PublicationId)); !errors.Is(err, ErrMissing) {
		t.Fatalf("resurrected history = %v", err)
	}
	if _, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: final.Receipt}); !errors.Is(err, ErrMissing) {
		t.Fatalf("resurrected Ack = %v", err)
	}
}

func TestProgressAndNativeCleanupAfterHistoryGC(t *testing.T) {
	f := newFixture(t)
	p := f.publish("one")
	frame := f.bind("mail", normal)
	res := f.pull("mail", normal)
	req := &pb.GetProgressRequest{Subscription: "mail", Partition: 1, Lane: normal}
	check := func(next, settled, backlog uint64, attempt uint32) {
		t.Helper()
		got, err := f.b.GetProgress(f.ctx, "publisher", req)
		if err != nil || got.HitchNext != next || got.EndOffset != 1 || got.SettledNext != settled ||
			got.CleanupLag != settled-next || got.Backlog != backlog || got.ActiveAttempt != attempt {
			t.Fatalf("GetProgress = %v, %v", got, err)
		}
	}
	check(0, 0, 1, 1)
	f.ack(res.Receipt)
	check(0, 1, 0, 0)
	f.db.now += 2592000000
	f.b.sweep(f.ctx)
	f.b.sweep(f.ctx)
	f.restart()
	scope := f.b.routes["mail"].lane(normal, 1)
	if done, err := f.b.bind(f.ctx, scope, frame); !done || err != nil {
		t.Fatalf("settled replay = %v, %v", done, err)
	}
	f.noReservation()
	check(0, 1, 0, 0)
	f.db.loseAckReply = true
	f.cleanup(normal)
	check(1, 1, 0, 0)
	if rows, err := f.db.Scan(f.ctx, historyPrefix(p.PublicationId, "mail"), "", 1); err != nil || len(rows) != 0 {
		t.Fatalf("archive survived physical GC: %v, %v", rows, err)
	}
	lookup := &pb.GetEventRequest{Lookup: &pb.GetEventRequest_OriginalEventId{OriginalEventId: frame.ID}}
	if _, err := f.b.GetEvent(f.ctx, "publisher", lookup); !errors.Is(err, ErrMissing) {
		t.Fatalf("expired Event = %v", err)
	}
	if _, ok := f.db.rows[eventKey(frame.ID)]; ok {
		t.Fatal("stale original Event lookup")
	}
	if _, ok := f.db.rows[pk(p.PublicationId)]; ok {
		t.Fatal("stale publication descriptor")
	}
}

func TestPartialHistoryExpiryPreservesOtherSubscription(t *testing.T) {
	f := newFixture(t, "mail", "audit")
	p := f.publish("one")
	frame := f.bind("mail", normal)
	f.ack(f.pull("mail", normal).Receipt)
	f.db.now += retention
	f.b.sweep(f.ctx)
	status, err := f.b.GetEvent(f.ctx, "publisher", eventByID(p.PublicationId))
	if err != nil || len(status.Subscriptions) != 2 || status.Subscriptions[0].Subscription != "audit" ||
		status.Subscriptions[0].State != pb.State_STATE_AWAITING_RELAY || status.Subscriptions[1].State != expired {
		t.Fatalf("partial history expiry = %v, %v", status, err)
	}
	if _, err := f.b.GetEvent(f.ctx, "mail-reader", eventByID(p.PublicationId)); !errors.Is(err, ErrMissing) {
		t.Fatalf("scoped expiry = %v", err)
	}
	f.bind("audit", normal)
	final := f.pull("audit", normal)
	if !proto.Equal(final.Delivery.Origin, status.Origin) {
		t.Fatal("lost original Event identity")
	}
	f.ack(final.Receipt)
	f.db.now += retention
	f.b.sweep(f.ctx)
	if _, ok := f.db.rows[eventKey(frame.ID)]; ok {
		t.Fatal("event mapping survived last expiry")
	}
}
