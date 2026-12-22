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
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/proto"
)

func TestHitch(t *testing.T) { exerciseHitch(t, false) }

func TestDirectHitch(t *testing.T) { exerciseHitch(t, true) }

func exerciseHitch(t *testing.T, embedded bool) {
	if os.Getenv("WHISTLE_INTEGRATION") != "1" {
		t.Skip("requires scripts/check-hitch.sh")
	}
	ctx := t.Context()
	f := newFixture(t)
	f.embedded = embedded
	for i, env := range f.env {
		if strings.HasPrefix(env, "WHISTLE_NAMESPACES=") {
			env = strings.Replace(env, `"name":"reconcile"`, `"name":"reconcile","tick_on_assignment":true,"tick_interval":"24h"`, 1)
			env = strings.Replace(env, `"name":"pull"`, `"name":"pull","max_in_flight":1,"min_interval":"5ms"`, 1)
			f.env[i] = strings.Replace(env, `"name":"push"`, `"name":"push","max_continuations":33,"retry":{"max_attempts":2,"initial_backoff":"250ms","jitter":true}`, 1)
		}
	}
	f.start()
	firstEpoch := f.acquisition(0)
	f.checkClientIdentities()
	if embedded {
		f.checkHostedRoutes()
		f.checkLostPublish()
		f.checkParity()
	}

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
	for _, name := range []string{
		"whistle_rpc_requests_total", "whistle_rpc_duration_seconds", "whistle_rpc_in_flight",
		"whistle_rpc_admission_capacity", "whistle_rpc_admission_in_flight", "whistle_rpc_admission_rejections_total",
		"whistle_storage_operations_total", "whistle_publications_total", "whistle_queue_sample_timestamp_seconds",
	} {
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
	checkReopen := f.checkNamespaces(reserved)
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
	stopping := time.Now()
	if embedded {
		f.checkDrain()
		firstEpoch = f.transferToStandby(firstEpoch)
		stopping = time.Now()
	} else {
		f.stop()
	}
	f.split = embedded
	f.start()
	epoch := f.acquisition(firstEpoch)
	t.Logf("Assignment handoff through authenticated Push, epochs %d to %d in %s", firstEpoch, epoch, time.Since(stopping))
	checkReopen()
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

	f.checkDeliveryControls()
	f.checkContinue()

	t.Log("enable periodic ticks and observe authenticated Push and Pull without a publisher")
	f.stop()
	for i, env := range f.env {
		if strings.HasPrefix(env, "WHISTLE_NAMESPACES=") {
			f.env[i] = strings.Replace(env, `"name":"jobs"`, `"name":"jobs","tick_interval":"2s"`, 1)
		}
	}
	start := time.Now().Truncate(2 * time.Second).UnixMilli()
	f.start()
	var previous int64
	for range 2 {
		// Periodic slots remain independent of the acquisition Tick on preview.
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
	f.stop()
}

// The periodic fallback runs only once per day. A new epoch must
// drive a distinct Push well before a fresh 30-second native deadline.
func (f *fixture) acquisition(last uint64) uint64 {
	f.t.Helper()
	select {
	case epoch := <-f.acquired:
		if epoch <= last {
			f.t.Fatalf("obsolete or duplicate acquisition %d after %d", epoch, last)
		}
		return epoch
	case <-time.After(12 * time.Second):
		f.t.Fatal("no acquisition Tick before handoff deadline")
		return 0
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
	f.waitPartitionSettled(sub, lane, 0, 1, offset)
}

func (f *fixture) waitPartitionSettled(sub string, lane sdk.Lane, partition, partitions uint32, offset uint64) {
	f.t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for {
		p, err := f.publisher.GetProgress(f.t.Context(), sub, lane, partition)
		if err == nil && p.Partitions == partitions && p.EndOffset == offset && p.HitchNext == offset && p.SettledNext == offset {
			return
		}
		if time.Now().After(deadline) || p.GetEndOffset() > offset || err == nil && p.Partitions != partitions {
			f.t.Fatalf("waiting for %s %v partition %d offset %d: %v, %v", sub, lane, partition, offset, p, err)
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

func (f *fixture) checkDeliveryControls() {
	t, ctx := f.t, f.t.Context()
	t.Log("reconcile and cancel a scheduled publication before relay")
	pending, err := f.publisher.Publish(ctx, &sdk.Message{Topic: "jobs", Id: "cancel", Data: []byte("future"), NotBefore: time.Now().Add(time.Hour).UnixMilli()})
	if err != nil {
		t.Fatal(err)
	}
	saved, err := f.publisher.LookupPublish(ctx, "jobs", "cancel")
	if err != nil || !saved.Duplicate || saved.PublicationId != pending.PublicationId {
		t.Fatalf("lookup = %v, %v", saved, err)
	}
	canceled, err := f.publisher.CancelScheduled(ctx, pending.PublicationId)
	if err != nil || canceled.State != sdk.StateCanceled || canceled.Actor != "publisher" {
		t.Fatalf("cancel = %v, %v", canceled, err)
	}

	t.Log("expire a paused Pull head without receiving it")
	pause := &sdk.SetPausedRequest{Subscription: "pull", OperationId: "maintenance", Paused: true}
	_, err = f.reader.SetPaused(ctx, pause)
	expectCode(t, err, connect.CodePermissionDenied)
	paused, err := f.operator.SetPaused(ctx, pause)
	if err != nil || !paused.Paused || paused.Revision != 1 {
		t.Fatalf("pause = %v, %v", paused, err)
	}
	expiring, err := f.publisher.Publish(ctx, &sdk.Message{Topic: "jobs", Id: "elapsed", Data: []byte("time limited"), ExpiresAt: time.Now().Add(5 * time.Second).UnixMilli()})
	if err != nil {
		t.Fatal(err)
	}
	f.waitSettled("pull", sdk.LaneNormal, 4)
	f.waitSettled("push", sdk.LaneNormal, 4)
	event, err := f.reader.GetEvent(ctx, sdk.ByPublicationID(expiring.PublicationId))
	if err != nil || len(event.Subscriptions) != 1 || event.Subscriptions[0].State != sdk.StateTTLExpired {
		t.Fatalf("expired = %v, %v", event, err)
	}

	t.Log("promote scheduled work, resume Pull and extend its lease")
	due := time.Now().Add(1500 * time.Millisecond).UnixMilli()
	scheduled, err := f.publisher.Publish(ctx, &sdk.Message{Topic: "jobs", Id: "later", Data: []byte("scheduled"), NotBefore: due})
	if err != nil {
		t.Fatal(err)
	}
	f.waitSettled("push", sdk.LaneNormal, 5)
	calls := f.pushes("later")
	if len(calls) != 1 || calls[0].PushDeadline <= due || calls[0].PushDeadline > calls[0].Deadline || calls[0].Message.NotBefore != due || len(f.pushes("cancel")) != 0 {
		t.Fatalf("unexpected scheduled Push %v", calls)
	}
	resumed, err := f.operator.SetPaused(ctx, &sdk.SetPausedRequest{Subscription: "pull", ExpectedRevision: paused.Revision, OperationId: "resume"})
	if err != nil || resumed.Paused || resumed.Revision != 2 {
		t.Fatalf("resume = %v, %v", resumed, err)
	}
	p := f.receive(sdk.LaneNormal, scheduled.PublicationId, 1)
	want := p.Delivery.Deadline + 10000
	extension, err := f.pull.ExtendLease(ctx, p.Receipt, want)
	if err != nil || extension.Deadline != want {
		t.Fatalf("extend = %v, %v", extension, err)
	}
	state, err := f.reader.GetSubscription(ctx, "pull")
	if err != nil || state.Paused || state.InFlight != 1 || state.MaxInFlight != 1 || state.MinIntervalMillis != 5 || state.Revision != 2 {
		t.Fatalf("flow = %v, %v", state, err)
	}
	f.confirmUnderPressure(p)
	f.waitSettled("pull", sdk.LaneNormal, 5)
	records := f.history(scheduled.PublicationId, "pull")
	if len(records) != 3 || !records[1].LeaseExtended || records[2].Deadline != want {
		t.Fatalf("extended lease history = %v", records)
	}
}

// Exercise both the standalone image and the separately hosted workers.
func (f *fixture) checkContinue() {
	t := f.t
	t.Log("continue one publication 33 times under a two-failure budget")
	msg := &sdk.Message{Topic: "jobs", Id: "bounded", Data: []byte("immutable")}
	pub, err := f.publisher.Publish(t.Context(), msg)
	if err != nil {
		t.Fatal(err)
	}
	f.confirm(f.receive(sdk.LaneNormal, pub.PublicationId, 1))
	f.waitSettled("pull", sdk.LaneNormal, 6)
	f.waitSettled("push", sdk.LaneNormal, 6)
	calls := f.pushes(msg.Id)
	rows := f.history(pub.PublicationId, "push")
	if len(calls) != 34 || len(rows) != 68 {
		t.Fatalf("got %d Push calls and %d history rows", len(calls), len(rows))
	}
	for i, d := range calls {
		h := rows[2*i+1]
		if d.Attempt != uint32(i+1) || d.PublicationId != pub.PublicationId || d.Offset != 5 || !proto.Equal(d.Message, msg) ||
			d.DeliveryId != h.DeliveryId || h.FailureCount != 0 || h.Checkpoint != uint64(min(i+1, 33)) || h.ContinuationCount != uint32(h.Checkpoint) {
			t.Fatalf("unexpected Push %d, history %v", i+1, h)
		}
		if i < 33 && (h.Outcome != sdk.StateContinued || h.HttpStatus != 409 || h.SettledNext != 5 || h.RetryAt != h.FinishedAt) ||
			i == 33 && (h.Outcome != sdk.StateAcknowledged || h.HttpStatus != 204 || h.SettledNext != 6) {
			t.Fatalf("unexpected close %v", h)
		}
	}
}
