package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/whistle/sdk"
	"google.golang.org/protobuf/proto"
)

func TestHitch(t *testing.T) {
	if os.Getenv("WHISTLE_INTEGRATION") != "1" {
		t.Skip("requires scripts/check-hitch.sh")
	}
	ctx := t.Context()
	f := newFixture(t)
	f.start()

	t.Log("publish, deduplicate and fan out to two protected Groups")
	first := &sdk.Message{
		Topic: "jobs", Id: "first", Data: bytes.Repeat([]byte{42}, 256<<10),
		Source: "fixture", Type: "job", ContentType: "application/octet-stream",
		CorrelationId: "batch", CausationId: "earlier", Attributes: map[string]string{"lang": "ja", "escaped": strings.Repeat("\x01", 15<<10)},
	}
	pub, err := f.publisher.Publish(ctx, first)
	if err != nil || pub.Duplicate || pub.DedupExpiresAt-pub.AdmittedAt != (7*24*time.Hour).Milliseconds() {
		t.Fatalf("first Publish: %v, %v", pub, err)
	}
	f.checkDuplicate(first, pub)
	scrape := f.metrics()
	for _, name := range []string{"whistle_rpc_requests_total", "whistle_storage_operations_total", "whistle_publications_total", "whistle_queue_sample_timestamp_seconds"} {
		if len(scrape[name].GetMetric()) == 0 {
			t.Fatalf("missing %s after Publish", name)
		}
	}
	changed := proto.CloneOf(first)
	changed.Attributes["lang"] = "en"
	_, err = f.publisher.Publish(ctx, changed)
	expectCode(t, err, connect.CodeAlreadyExists)
	_, err = f.pull.Publish(ctx, first)
	expectCode(t, err, connect.CodePermissionDenied)
	_, err = f.reader.Pull(ctx, "pull", sdk.LaneNormal, 0, "reader")
	expectCode(t, err, connect.CodePermissionDenied)
	_, err = f.publisher.Pull(ctx, "push", sdk.LaneNormal, 0, "publisher")
	expectCode(t, err, connect.CodePermissionDenied)

	reserved := f.receive(sdk.LaneNormal, pub.PublicationId, 1)
	if !proto.Equal(reserved.Delivery.Message, first) {
		t.Fatal("payload or metadata changed")
	}
	before, err := f.reader.GetEvent(ctx, sdk.ByPublicationID(pub.PublicationId))
	if err != nil || len(before.Subscriptions) != 1 || before.Subscriptions[0].Subscription != "pull" || before.Subscriptions[0].State != sdk.StateActive {
		t.Fatalf("scoped GetEvent: %v, %v", before, err)
	}
	f.waitSettled("push", sdk.LaneNormal, 1)
	pushed := f.pushes(first.Id)
	if len(pushed) != 2 || pushed[0].Attempt != 1 || pushed[1].Attempt != 2 || pushed[0].DeliveryId == pushed[1].DeliveryId ||
		!proto.Equal(pushed[1].Origin, reserved.Delivery.Origin) || !proto.Equal(pushed[1].Message, first) {
		t.Fatalf("unexpected Push retry or origin, got %d calls", len(pushed))
	}
	pushHistory := f.history(pub.PublicationId, "push")
	if len(pushHistory) != 4 || pushHistory[1].ReasonCode != sdk.ReasonHTTPRejected || pushHistory[1].HttpStatus != 503 ||
		pushHistory[3].Outcome != sdk.StateAcknowledged || pushHistory[3].HttpStatus != 204 {
		t.Fatalf("Push history: %v", pushHistory)
	}

	t.Log("restart with an active Pull attempt, expire without polling, then ACK")
	f.stop()
	f.start()
	f.checkDuplicate(first, pub)
	expiryDeadline := time.Now().Add(45 * time.Second)
	for {
		history := f.history(pub.PublicationId, "pull")
		if len(history) == 2 && history[1].ReasonCode == sdk.ReasonLeaseExpired {
			break
		}
		if len(history) > 1 || time.Now().After(expiryDeadline) {
			t.Fatalf("reservation did not expire autonomously: %v", history)
		}
		time.Sleep(500 * time.Millisecond)
	}
	_, err = f.pull.Ack(ctx, reserved.Receipt)
	expectCode(t, err, connect.CodeFailedPrecondition)
	recovered := f.receive(sdk.LaneNormal, pub.PublicationId, 2)
	if !proto.Equal(recovered.Delivery.Origin, reserved.Delivery.Origin) || bytes.Equal(recovered.Receipt.AckToken, reserved.Receipt.AckToken) {
		t.Fatal("recovery lost origin or reused a receipt")
	}
	f.confirm(recovered)
	f.waitSettled("pull", sdk.LaneNormal, 1)
	byOrigin, err := f.publisher.GetEvent(ctx, sdk.ByOriginalEventID(reserved.Delivery.Origin.EventId))
	if err != nil || byOrigin.PublicationId != pub.PublicationId || len(byOrigin.Subscriptions) != 2 {
		t.Fatalf("GetEvent by original ID: %v, %v", byOrigin, err)
	}
	for _, s := range byOrigin.Subscriptions {
		if s.State != sdk.StateAcknowledged || s.HistoryExpiresAt <= 0 {
			t.Fatalf("unexpected final state: %v", s)
		}
	}

	t.Log("dead-letter two messages on the same partition")
	a := f.failCycle("second", 1)
	b := f.failCycle("third", 2)
	f.waitSettled("pull", sdk.LaneNormal, 3)
	f.waitSettled("push", sdk.LaneNormal, 3)
	f.operate(a, b)
	f.waitSettled("pull", sdk.LaneRedrive, 1)
	f.waitSettled("pull", sdk.LaneNormal, 3)
	f.waitSettled("push", sdk.LaneNormal, 3)
	f.waitSettled("push", sdk.LaneRedrive, 0)
	if len(f.pushes("first")) != 2 || len(f.pushes("second")) != 1 || len(f.pushes("third")) != 1 {
		t.Fatal("redrive leaked to the other subscription or a settled Push was replayed")
	}

	t.Log("enable periodic ticks and observe authenticated Push and Pull without a publisher")
	f.stop()
	for i, env := range f.env {
		if strings.HasPrefix(env, "WHISTLE_TOPICS=") {
			f.env[i] = strings.Replace(env, `"name":"jobs"`, `"name":"jobs","tick_interval":"2s"`, 1)
		}
	}
	start := time.Now().Truncate(2 * time.Second).UnixMilli()
	f.start()
	var previous int64
	for range 2 {
		// After a restart the previous native assignment can outlive a
		// single long poll, even while new publications are accepted.
		p := f.receiveNext(sdk.LaneNormal, 1)
		m := p.Delivery.Message
		var tick struct {
			Interval int64 `json:"interval_seconds"`
			Slot     int64 `json:"slot_start_ms"`
		}
		if m.Topic != "jobs" || m.Source != "whistle" || m.Type != "whistle.tick.v1" || m.ContentType != "application/json" ||
			json.Unmarshal(m.Data, &tick) != nil || tick.Interval != 2 || tick.Slot%2000 != 0 ||
			tick.Slot < start || tick.Slot > time.Now().UnixMilli() || tick.Slot == previous ||
			m.Id != fmt.Sprintf("whistle.tick.v1/2/%d", tick.Slot/1000) {
			t.Fatalf("invalid periodic tick: %v", m)
		}
		previous = tick.Slot
		f.confirm(p)
		deadline := time.Now().Add(45 * time.Second)
		for len(f.pushes(m.Id)) == 0 && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
		}
		calls := f.pushes(m.Id)
		if len(calls) == 0 || calls[0].PublicationId != p.Delivery.PublicationId || !proto.Equal(calls[0].Message, m) {
			t.Fatalf("missing or mismatched periodic Push for %s", m.Id)
		}
	}
}

func expectCode(t *testing.T, err error, want connect.Code) {
	t.Helper()
	if err == nil || connect.CodeOf(err) != want {
		t.Fatalf("expected %v, got %v", want, err)
	}
}

func (f *fixture) checkDuplicate(msg *sdk.Message, original *sdk.PublishResponse) {
	f.t.Helper()
	got, err := f.publisher.Publish(f.t.Context(), proto.CloneOf(msg))
	want := proto.CloneOf(original)
	want.Duplicate = true
	if err != nil || !proto.Equal(got, want) {
		f.t.Fatalf("duplicate changed receipt: %v, %v", got, err)
	}
}

func (f *fixture) waitSettled(sub string, lane sdk.Lane, offset uint64) {
	f.t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for {
		p, err := f.publisher.GetProgress(f.t.Context(), sub, lane, 0)
		if err == nil && p.Partitions == 1 && p.EndOffset == offset && p.HitchNext == offset && p.SettledNext == offset {
			return
		}
		if time.Now().After(deadline) || p.GetEndOffset() > offset {
			f.t.Fatalf("waiting for %s %v offset %d: %v, %v", sub, lane, offset, p, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (f *fixture) receive(lane sdk.Lane, id string, attempt uint32) *sdk.PullResponse {
	f.t.Helper()
	p := f.receiveNext(lane, attempt)
	if p.Delivery.PublicationId != id {
		f.t.Fatalf("unexpected Pull publication %s, want %s", p.Delivery.PublicationId, id)
	}
	return p
}

func (f *fixture) receiveNext(lane sdk.Lane, attempt uint32) *sdk.PullResponse {
	f.t.Helper()
	for range 3 {
		p, err := f.pull.Pull(f.t.Context(), "pull", lane, 0, "worker")
		// Hitch may explicitly decline admission under persistence pressure.
		// Bound backoff within the poll budget and never retry UNKNOWN.
		if connect.CodeOf(err) == connect.CodeResourceExhausted {
			f.t.Log("Pull admission rejected, backing off")
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if err != nil {
			f.t.Fatalf("Pull: %v", err)
		}
		if p.Delivery == nil {
			continue
		}
		if p.Delivery.PublicationId == "" || p.Delivery.Attempt != attempt || p.Delivery.Deadline <= time.Now().UnixMilli() {
			f.t.Fatalf("unexpected Pull reservation for %s attempt %d", p.Delivery.PublicationId, p.Delivery.Attempt)
		}
		return p
	}
	f.t.Fatal("no delivery after three long polls")
	return nil
}

func (f *fixture) confirm(p *sdk.PullResponse) {
	f.t.Helper()
	ctx := f.t.Context()
	for range 2 {
		confirmed, err := f.pull.Ack(ctx, p.Receipt)
		if err != nil || confirmed.Disposition != sdk.StateAcknowledged || confirmed.SettledNext != p.Delivery.Offset+1 {
			f.t.Fatalf("Ack: %v, %v", confirmed, err)
		}
	}
	_, err := f.pull.Nack(ctx, p.Receipt, sdk.ReasonDependencyFailure)
	expectCode(f.t, err, connect.CodeFailedPrecondition)
	_, err = f.reader.Ack(ctx, p.Receipt)
	expectCode(f.t, err, connect.CodePermissionDenied)
}

func (f *fixture) history(publication, sub string) []*sdk.HistoryRecord {
	f.t.Helper()
	req := &sdk.ListDeliveryHistoryRequest{PublicationId: publication, Subscription: sub, PageSize: 3}
	var records []*sdk.HistoryRecord
	for {
		page, err := f.publisher.ListDeliveryHistory(f.t.Context(), req)
		if err != nil {
			f.t.Fatalf("ListDeliveryHistory: %v", err)
		}
		if len(page.Records) > 3 || len(page.Records) == 0 && page.NextPageToken != "" {
			f.t.Fatal("invalid history page")
		}
		for _, r := range page.Records {
			if r.PublicationId != publication || r.Subscription != sub || len(records) > 0 && r.Revision <= records[len(records)-1].Revision {
				f.t.Fatal("history crossed scope or replayed a revision")
			}
			records = append(records, r)
		}
		if page.NextPageToken == "" {
			return records
		}
		req.PageToken = page.NextPageToken
	}
}
