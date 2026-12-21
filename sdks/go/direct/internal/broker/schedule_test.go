package broker

import (
	"bytes"
	"errors"
	"testing"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

func (f *fixture) schedule(id string, start, end int64) (*pb.PublishRequest, string) {
	f.t.Helper()
	req := message(id)
	req.Message.NotBefore, req.Message.ExpiresAt = start, end
	p, err := f.b.Publish(f.ctx, "publisher", req)
	if err != nil || p.GetDuplicate() || p.GetPublicationId() == "" {
		f.t.Fatalf("schedule = %v, %v", p, err)
	}
	return req, p.PublicationId
}

func (f *fixture) checkSchedule(id string, state pb.State) *pb.GetEventResponse {
	f.t.Helper()
	event, err := f.b.GetEvent(f.ctx, "publisher", eventByID(id))
	if err != nil || event.Origin != nil || len(event.Subscriptions) != len(f.topics[0].Subscriptions) {
		f.t.Fatalf("before relay = %v, %v", event, err)
	}
	for _, sub := range event.Subscriptions {
		if sub.State != state || sub.Attempt != 0 || sub.Revision != 0 {
			f.t.Fatalf("want %v before relay, got %v", state, sub)
		}
	}
	if history := f.history(id); len(history) != 0 {
		f.t.Fatalf("unexpected attempt before relay: %v", history)
	}
	return event
}

func TestScheduleAdmission(t *testing.T) {
	f := newFixture(t)
	now := f.db.now
	for _, bounds := range [][2]int64{{-1, 0}, {0, -1}, {0, now}, {now, now - 1}, {now + 1, now + 1}, {now + 2, now + 1}} {
		req := message("bad")
		req.Message.NotBefore, req.Message.ExpiresAt = bounds[0], bounds[1]
		if _, err := f.b.Publish(f.ctx, "publisher", req); !errors.Is(err, ErrInvalid) {
			t.Fatalf("accepted invalid bounds %v: %v", bounds, err)
		}
	}
	req, id := f.schedule("now", now, now+1)
	f.checkSchedule(id, pb.State_STATE_AWAITING_RELAY)
	if len(f.db.logs["jobs"]) != 1 {
		t.Fatal("inclusive start did not publish immediately")
	}
	f.db.now++
	if got, err := f.b.Publish(f.ctx, "publisher", req); err != nil || !got.GetDuplicate() || got.PublicationId != id {
		t.Fatalf("replay after TTL = %v, %v", got, err)
	}
	for _, change := range []func(*pb.Message){
		func(m *pb.Message) { m.NotBefore-- },
		func(m *pb.Message) { m.ExpiresAt++ },
	} {
		other := proto.CloneOf(req)
		change(other.Message)
		if _, err := f.b.Publish(f.ctx, "publisher", other); !errors.Is(err, ErrUsed) {
			t.Fatalf("changed bounds = %v", err)
		}
	}
}

func TestSchedulePromotionAndBinding(t *testing.T) {
	f := newFixture(t, "mail", "audit")
	start := f.db.now + 100
	req, id := f.schedule("later", start, start+10000)
	if event := f.checkSchedule(id, pb.State_STATE_SCHEDULED); event.NotBefore != start || event.ExpiresAt != start+10000 {
		t.Fatalf("bounds = %v", event)
	}
	encoded, _ := wire.Marshal(req.Message)
	if !bytes.Equal(encoded, f.db.rows[stagedKey(id)].Value) {
		t.Fatal("body is not the immutable protobuf")
	}
	f.restart()
	f.db.now = start - 1
	f.b.sweep(f.ctx)
	immediate := f.publish("immediate")
	if len(f.db.logs["jobs"]) != 1 || f.db.logs["jobs"][0].Key != pk(immediate.PublicationId) {
		t.Fatal("a future publication occupied the head")
	}
	frame := f.bind("mail", normal)
	f.ack(f.pull("mail", normal).Receipt)
	if err := f.db.Ack(f.ctx, f.b.routes["mail"].lane(normal, 1), "native", frame.Token); err != nil {
		t.Fatal(err)
	}
	f.db.now++
	due := dueKey("schedule", start, id)
	row := f.db.rows[due]
	f.db.loseReply = true
	if err := f.b.maintain(f.ctx, "schedule", row, f.db.now); !errors.Is(err, storage.ErrUnknown) {
		t.Fatalf("unconfirmed release = %v", err)
	}
	f.restart()
	if err := f.b.maintain(f.ctx, "schedule", row, f.db.now); err != nil {
		t.Fatal(err)
	}
	if len(f.db.logs["jobs"]) != 2 || f.db.rows[stagedKey(id)].Value != nil || f.db.rows[due].Value != nil {
		t.Fatal("stale sweep repeated promotion or retained staged data")
	}
	f.checkSchedule(id, pb.State_STATE_AWAITING_RELAY)
	if _, err := f.b.CancelScheduled(f.ctx, "publisher", &pb.CancelScheduledRequest{PublicationId: id}); !errors.Is(err, ErrStale) {
		t.Fatalf("cancel after release = %v", err)
	}
	f.db.now = start - 50
	f.bind("mail", normal)
	life, err := read[lifecycle](f.b.transaction(f.ctx), rowKey(id, "mail"))
	if err != nil || life.Clock != start || life.TTL != req.Message.ExpiresAt || f.db.rows[dueKey("ttl", life.TTL, ref(id, "mail"))].Value == nil {
		t.Fatalf("bound lifecycle = %v, %v", life, err)
	}
	if p := f.pull("mail", normal); !proto.Equal(p.Delivery.Message, req.Message) {
		t.Fatalf("message changed on release: %v", p)
	}
}

func TestScheduleCancelReplayAndGC(t *testing.T) {
	f := newFixture(t, "mail", "audit")
	req, id := f.schedule("cancel", f.db.now+1, 0)
	cancel := &pb.CancelScheduledRequest{PublicationId: id}
	lookup := &pb.LookupPublishRequest{Topic: "jobs", Id: "cancel"}
	for _, caller := range []string{"", "mail-reader", "mail-worker", "mail-operator"} {
		if _, err := f.b.CancelScheduled(f.ctx, caller, cancel); !errors.Is(err, ErrDenied) {
			t.Fatalf("unauthorized cancel = %v", err)
		}
		if _, err := f.b.LookupPublish(f.ctx, caller, lookup); !errors.Is(err, ErrDenied) {
			t.Fatalf("unauthorized lookup = %v", err)
		}
	}
	f.db.now++ // Due, but still cancelable until promoted.
	at := f.db.now
	f.db.loseReply = true
	if _, err := f.b.CancelScheduled(f.ctx, "publisher", cancel); !errors.Is(err, storage.ErrUnknown) {
		t.Fatalf("unconfirmed cancellation = %v", err)
	}
	f.restart()
	f.db.now++
	f.b.sweep(f.ctx)
	got, err := f.b.CancelScheduled(f.ctx, "publisher", cancel)
	if err != nil || got.State != pb.State_STATE_CANCELED || got.CanceledAt != at || got.Actor != "publisher" {
		t.Fatalf("cancel replay = %v, %v", got, err)
	}
	event := f.checkSchedule(id, pb.State_STATE_CANCELED)
	if event.CanceledAt != at || event.CanceledBy != "publisher" || event.Subscriptions[0].HistoryExpiresAt != at+retention {
		t.Fatalf("cancellation audit = %v", event)
	}
	if p, err := f.b.Publish(f.ctx, "publisher", req); err != nil || !p.GetDuplicate() || p.PublicationId != id {
		t.Fatalf("canceled replay = %v, %v", p, err)
	}
	if len(f.db.logs) != 0 || f.db.rows[stagedKey(id)].Value != nil {
		t.Fatal("canceled work retained its payload or was released")
	}
	f.db.now = at + retention - 1
	f.checkSchedule(id, pb.State_STATE_CANCELED)
	f.db.now++
	if _, err := f.b.CancelScheduled(f.ctx, "publisher", cancel); !errors.Is(err, ErrMissing) {
		t.Fatalf("cancellation after GC = %v", err)
	}
	f.db.now = at
	if _, err := f.b.GetEvent(f.ctx, "publisher", eventByID(id)); !errors.Is(err, ErrMissing) {
		t.Fatalf("rollback after GC = %v", err)
	}
}

func TestScheduleTTLWinsBeforeRelease(t *testing.T) {
	for _, first := range []string{"sweep", "history", "status", "cancel"} {
		t.Run(first, func(t *testing.T) {
			f := newFixture(t)
			stop := f.db.now + 2
			_, id := f.schedule("due", stop-1, stop)
			f.db.now = stop
			switch first {
			case "sweep":
				f.b.sweep(f.ctx)
			case "history":
				f.history(id)
			case "status":
				f.checkSchedule(id, ttlExpired)
			case "cancel":
				if _, err := f.b.CancelScheduled(f.ctx, "publisher", &pb.CancelScheduledRequest{PublicationId: id}); !errors.Is(err, ErrStale) {
					t.Fatalf("cancel at expiry = %v", err)
				}
			}
			f.db.now--
			f.restart()
			f.b.sweep(f.ctx)
			if event := f.checkSchedule(id, ttlExpired); event.Subscriptions[0].HistoryExpiresAt != stop+retention {
				t.Fatalf("retention = %v", event)
			}
			if len(f.db.logs) != 0 || f.db.rows[stagedKey(id)].Value != nil {
				t.Fatal("expired work retained its payload or was released")
			}
			f.db.now = stop + retention
			f.b.sweep(f.ctx)
			if f.db.rows[pk(id)].Value != nil || f.db.rows[dueKey("schedule-gc", f.db.now, id)].Value != nil {
				t.Fatal("expired publication survived schedule GC")
			}
		})
	}
}

func TestLookupPublishExpiryAndReuse(t *testing.T) {
	f := newFixture(t)
	key := &pb.LookupPublishRequest{Topic: "jobs", Id: "later"}
	if _, err := f.b.LookupPublish(f.ctx, "publisher", key); !errors.Is(err, ErrMissing) {
		t.Fatalf("absent lookup = %v", err)
	}
	now := f.db.now
	_, original := f.schedule(key.Id, now+2*window, 0)
	revision := f.db.revision
	f.db.now += window - 1
	p, err := f.b.LookupPublish(f.ctx, "publisher", key)
	if err != nil || !p.GetDuplicate() || p.PublicationId != original || p.AdmittedAt != now ||
		p.DedupExpiresAt != now+window || f.db.revision != revision {
		t.Fatalf("lookup changed live admission = %v, %v", p, err)
	}
	f.db.now++
	f.db.fail = storage.ErrFull
	if _, err = f.b.LookupPublish(f.ctx, "publisher", key); !errors.Is(err, storage.ErrFull) {
		t.Fatalf("expiry without persisted clock = %v", err)
	}
	if _, err = f.b.LookupPublish(f.ctx, "publisher", key); !errors.Is(err, ErrMissing) {
		t.Fatalf("exclusive cutoff = %v", err)
	}
	f.restart()
	f.db.now = now
	if _, err = f.b.LookupPublish(f.ctx, "publisher", key); !errors.Is(err, ErrMissing) {
		t.Fatalf("rollback restored slot = %v", err)
	}
	next := f.publish("later")
	if next.PublicationId == original || next.AdmittedAt != now+window {
		t.Fatalf("replacement = %v", next)
	}
	f.checkSchedule(original, pb.State_STATE_SCHEDULED)
	if _, err = f.b.CancelScheduled(f.ctx, "publisher", &pb.CancelScheduledRequest{PublicationId: original}); err != nil {
		t.Fatal(err)
	}
	if got, err := f.b.LookupPublish(f.ctx, "publisher", key); err != nil || got.PublicationId != next.PublicationId {
		t.Fatalf("older cancellation affected new admission = %v, %v", got, err)
	}
}

func TestLookupPublishConcurrentReuse(t *testing.T) {
	f := newFixture(t)
	old := f.publish("again")
	f.db.now = old.DedupExpiresAt
	_, _, key := publicationKeys("jobs", "again")
	var replacement *pb.PublishResponse
	f.b.store = &afterRead{Store: f.db, key: key, run: func() { replacement = f.publish("again") }}
	p, err := f.b.LookupPublish(f.ctx, "publisher", &pb.LookupPublishRequest{Topic: "jobs", Id: "again"})
	if err != nil || p.GetPublicationId() != replacement.GetPublicationId() || p.GetPublicationId() == old.PublicationId {
		t.Fatalf("lookup racing replacement = %v, %v", p, err)
	}
}

func TestScheduleCancelRacesPromotion(t *testing.T) {
	for _, winner := range []string{"cancel", "sweep"} {
		t.Run(winner, func(t *testing.T) {
			f := newFixture(t)
			_, id := f.schedule("pending", f.db.now+1, 0)
			f.db.now++
			cancel := func() error {
				_, err := f.b.CancelScheduled(f.ctx, "publisher", &pb.CancelScheduledRequest{PublicationId: id})
				return err
			}
			promote := func() { f.b.sweep(f.ctx) }
			hook := &afterRead{Store: f.db, key: pk(id)}
			f.b.store = hook
			if winner == "cancel" {
				hook.run = func() {
					if err := cancel(); err != nil {
						t.Fatal(err)
					}
				}
				promote()
				f.checkSchedule(id, pb.State_STATE_CANCELED)
				if len(f.db.logs["jobs"]) != 0 {
					t.Fatal("stale sweep published canceled work")
				}
			} else {
				hook.run = promote
				if err := cancel(); !errors.Is(err, ErrStale) {
					t.Fatalf("stale cancel = %v", err)
				}
				f.checkSchedule(id, pb.State_STATE_AWAITING_RELAY)
				if len(f.db.logs["jobs"]) != 1 {
					t.Fatal("promotion did not publish exactly one event")
				}
			}
		})
	}
}
