package integration

import (
	"bytes"

	"connectrpc.com/connect"
	"github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/proto"
)

func (f *fixture) failCycle(id string, offset uint64) *sdk.DeadLetter {
	t := f.t
	t.Helper()
	ctx := t.Context()
	msg := &sdk.Message{Topic: "jobs", Id: id, Data: []byte("work-" + id)}
	pub, err := f.publisher.Publish(ctx, msg)
	if err != nil || pub.Duplicate {
		t.Fatalf("Publish %s: %v", id, err)
	}
	var ref string
	for attempt := uint32(1); attempt <= 5; attempt++ {
		p := f.receive(sdk.LaneNormal, pub.PublicationId, attempt)
		if p.Delivery.Offset != offset || !proto.Equal(p.Delivery.Message, msg) {
			t.Fatal("unexpected poison message")
		}
		nack, err := f.pull.Nack(ctx, p.Receipt, sdk.ReasonInvalidData)
		if err != nil {
			t.Fatalf("Nack attempt %d: %v", attempt, err)
		}
		repeat, err := f.pull.Nack(ctx, p.Receipt, sdk.ReasonInvalidData)
		if err != nil || !proto.Equal(repeat, nack) {
			t.Fatalf("Nack replay: %v, %v", repeat, err)
		}
		if attempt < 5 {
			if nack.Disposition != sdk.StateRetryWaiting || nack.SettledNext != offset || nack.RetryAt == 0 || nack.DeadLetterId != "" {
				t.Fatalf("retry decision: %v", nack)
			}
		} else {
			if nack.Disposition != sdk.StateDeadLettered || nack.SettledNext != offset+1 || nack.DeadLetterId == "" {
				t.Fatalf("dead-letter decision: %v", nack)
			}
			ref = nack.DeadLetterId
		}
	}
	records := f.history(pub.PublicationId, "pull")
	if len(records) != 10 || records[9].DeadLetterId != ref {
		t.Fatalf("unexpected DLQ history: %v", records)
	}
	for i, delay := range []int64{1000, 2000, 4000, 8000} {
		closed, following := records[i*2+1], records[i*2+2]
		if closed.RetryAt-closed.FinishedAt != delay || following.ReservedAt < closed.RetryAt {
			t.Fatalf("early or incorrect retry: %v, %v", closed, following)
		}
	}
	get := &sdk.GetDeadLetterRequest{DeadLetterId: ref}
	meta, err := f.restricted.GetDeadLetter(ctx, get)
	if err != nil || meta.Message != nil || meta.DeadLetter.GetPublicationId() != pub.PublicationId || meta.DeadLetter.State != sdk.StateDeadLettered {
		t.Fatalf("restricted DLQ metadata: %v, %v", meta, err)
	}
	get.IncludePayload = true
	_, err = f.restricted.GetDeadLetter(ctx, get)
	expectCode(t, err, connect.CodePermissionDenied)
	full, err := f.operator.GetDeadLetter(ctx, get)
	if err != nil || !proto.Equal(full.Message, msg) || !proto.Equal(full.DeadLetter, meta.DeadLetter) {
		t.Fatalf("DLQ payload unavailable: %v", err)
	}
	return full.DeadLetter
}

func (f *fixture) operate(a, b *sdk.DeadLetter) {
	t := f.t
	t.Helper()
	ctx := t.Context()
	t.Log("page through open entries, redrive one, discard the other")
	list := &sdk.ListDeadLettersRequest{Subscription: "pull", PageSize: 1}
	_, err := f.reader.ListDeadLetters(ctx, list)
	expectCode(t, err, connect.CodePermissionDenied)
	for i, want := range []*sdk.DeadLetter{a, b} {
		page, err := f.operator.ListDeadLetters(ctx, list)
		if err != nil || len(page.DeadLetters) != 1 || !proto.Equal(page.DeadLetters[0], want) || (page.NextPageToken == "") != (i == 1) {
			t.Fatalf("open DLQ page: %v, %v", page, err)
		}
		list.PageToken = page.NextPageToken
	}
	pinned := &sdk.ListDeliveryHistoryRequest{PublicationId: a.PublicationId, Subscription: "pull", PageSize: 5}
	page, err := f.reader.ListDeliveryHistory(ctx, pinned)
	if err != nil || len(page.Records) != 5 || page.NextPageToken == "" {
		t.Fatalf("history page: %v, %v", page, err)
	}
	pinned.PageToken = page.NextPageToken
	wrongScope := proto.CloneOf(pinned)
	wrongScope.PublicationId = b.PublicationId
	_, err = f.reader.ListDeliveryHistory(ctx, wrongScope)
	expectCode(t, err, connect.CodeFailedPrecondition)

	redrive := &sdk.RedriveRequest{DeadLetterId: a.DeadLetterId, ExpectedRevision: a.Revision, OperationId: "retry-after-fix", ReasonCode: sdk.ReasonRemediated}
	action, err := f.operator.Redrive(ctx, redrive)
	if err != nil || action.Cycle != 1 || action.Action.GetActor() != "admin" || action.Action.OperationId != redrive.OperationId {
		t.Fatalf("Redrive: %v, %v", action, err)
	}
	repeated, err := f.operator.Redrive(ctx, redrive)
	if err != nil || !proto.Equal(action, repeated) {
		t.Fatalf("Redrive replay: %v, %v", repeated, err)
	}
	p := f.receive(sdk.LaneRedrive, a.PublicationId, 1)
	d := p.Delivery
	if d.Cycle != 1 || !proto.Equal(d.Origin, a.Origin) || bytes.Equal(d.TransportEventId, a.Origin.EventId) || string(d.Message.Data) != "work-second" {
		t.Fatal("redrive lost original identity or changed payload")
	}
	f.confirm(p)
	_, err = f.publisher.GetEvent(ctx, sdk.ByOriginalEventID(d.TransportEventId))
	expectCode(t, err, connect.CodeNotFound)

	tail, err := f.reader.ListDeliveryHistory(ctx, pinned)
	if err != nil || len(tail.Records) != 5 || tail.NextPageToken != "" || tail.Records[4].Outcome != sdk.StateDeadLettered {
		t.Fatalf("history high-water revision changed: %v, %v", tail, err)
	}
	records := f.history(a.PublicationId, "pull")
	if len(records) != 14 || records[10].OperationId != redrive.OperationId || records[13].Outcome != sdk.StateAcknowledged {
		t.Fatalf("redrive history: %v", records)
	}

	discard := &sdk.DiscardRequest{DeadLetterId: b.DeadLetterId, ExpectedRevision: b.Revision, OperationId: "discard-obsolete", ReasonCode: sdk.ReasonObsolete}
	_, err = f.restricted.Discard(ctx, discard)
	expectCode(t, err, connect.CodePermissionDenied)
	final, err := f.operator.Discard(ctx, discard)
	if err != nil || final.Action.GetOutcome() != sdk.StateDiscarded || final.Action.Actor != "admin" {
		t.Fatalf("Discard: %v, %v", final, err)
	}
	again, err := f.operator.Discard(ctx, discard)
	if err != nil || !proto.Equal(final, again) {
		t.Fatalf("Discard replay: %v, %v", again, err)
	}
	redrive.DeadLetterId, redrive.ExpectedRevision = b.DeadLetterId, b.Revision
	_, err = f.operator.Redrive(ctx, redrive)
	expectCode(t, err, connect.CodeFailedPrecondition)
	empty, err := f.operator.ListDeadLetters(ctx, list)
	if err != nil || len(empty.DeadLetters) != 0 || empty.NextPageToken != "" {
		t.Fatalf("resolved entries remained open: %v, %v", empty, err)
	}
}
