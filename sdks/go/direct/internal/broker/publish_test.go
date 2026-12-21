package broker

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

func TestManifestAndGrants(t *testing.T) {
	for name, mutate := range map[string]func(*fixture){
		"native Ack ahead": func(f *fixture) {
			f.publish("unexpected")
			f.db.next[f.b.routes["mail"].lane(normal, 1)] = 1
		},
		"ambiguous operator": func(f *fixture) {
			ops := f.topics[0].Subscriptions[0].Operators
			ops[1].ClientURI = ops[0].ClientURI
		},
		"wrong principal":      func(f *fixture) { f.topics[0].Subscriptions[0].Principal = "unknown" },
		"wrong partitions":     func(f *fixture) { f.topics[0].Subscriptions[0].Partitions = 1 },
		"no operator":          func(f *fixture) { f.topics[0].Subscriptions[0].Operators = nil },
		"redrive source alias": func(f *fixture) { f.topics[0].Subscriptions[0].RedriveTopic = "jobs" },
		"changed layout":       func(f *fixture) { f.topics[0].Subscriptions[0].RedriveTopic = "different" },
		"restored cluster":     func(f *fixture) { f.db.incarnation = "restored" },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			mutate(f)
			if _, err := New(f.ctx, f.db, "flint", f.topics); err == nil {
				t.Fatal("invalid deployment accepted")
			}
		})
	}
}

func TestSharedClientURIKeepsGrantsScoped(t *testing.T) {
	const caller = "spiffe://test/shared"
	f := newFixture(t, "mail", "audit", "private")
	groups := f.topics[0].Subscriptions
	groups[0].PullClientURI = caller
	groups[0].HistoryClientURI = caller
	groups[0].Operators[0].ClientURI = caller
	groups[1].Operators[1].ClientURI = caller
	f.restart()
	p := f.publish("example")
	event, err := f.b.GetEvent(f.ctx, caller, eventByID(p.PublicationId))
	if err != nil || len(event.Subscriptions) != 2 || event.Subscriptions[0].Subscription != "audit" || event.Subscriptions[1].Subscription != "mail" {
		t.Fatalf("unexpected visible subscriptions %v, %v", event, err)
	}
	for _, tc := range []struct{ group, actor string }{{"mail", "operator"}, {"audit", "limited"}} {
		_, grant, err := f.b.operator(caller, deadID(p.PublicationId, tc.group, 1))
		if err != nil || grant.operator != tc.actor || grant.discard != (tc.group == "mail") || grant.payload != (tc.group == "mail") {
			t.Fatalf("unexpected operator grant for %s: %v, %v", tc.group, grant, err)
		}
	}
	if _, _, err := f.b.operator(caller, deadID(p.PublicationId, "private", 1)); !errors.Is(err, ErrDenied) {
		t.Fatalf("unexpected private operator grant: %v", err)
	}
	f.bind("mail", normal)
	req := &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "worker"}
	if got, err := f.b.Pull(f.ctx, caller, req); err != nil || got.Receipt == nil {
		t.Fatalf("missing Pull grant: %v, %v", got, err)
	}
	req.Subscription = "audit"
	if _, err := f.b.Pull(f.ctx, caller, req); !errors.Is(err, ErrDenied) {
		t.Fatalf("unexpected audit Pull grant: %v", err)
	}
}

func TestSharedPublisherURI(t *testing.T) {
	const caller = "spiffe://test/publisher"
	f := newFixture(t, "mail", "audit")
	// Start the two Topics against an empty Keyspace.
	clear(f.db.rows)
	groups := f.topics[0].Subscriptions
	f.topics = []Topic{
		{Name: "jobs", PublishClientURI: caller, TickInterval: time.Second, Subscriptions: groups[:1]},
		{Name: "events", PublishClientURI: caller, Subscriptions: groups[1:]},
	}
	f.restart()
	for _, topic := range []string{"jobs", "events"} {
		req := message("one")
		req.Message.Topic = topic
		if _, err := f.b.Publish(f.ctx, caller, req); err != nil {
			t.Fatalf("Publish on %s: %v", topic, err)
		}
		if _, err := f.b.Publish(f.ctx, caller+"/other", req); !errors.Is(err, ErrDenied) {
			t.Fatalf("non-matching URI replayed Publish on %s: %v", topic, err)
		}
	}
	if grants := f.b.auth(caller); grants.publishers["jobs"].tickInterval != time.Second || grants.publishers["events"].tickInterval != 0 {
		t.Fatal("expected separate tick policies")
	}
}

func TestPublishValidation(t *testing.T) {
	f := newFixture(t)
	for _, caller := range []string{"", "mail-worker", "mail-reader", "mail-operator"} {
		if _, err := f.b.Publish(f.ctx, caller, message("ref")); !errors.Is(err, ErrDenied) {
			t.Fatalf("Publish = %v", err)
		}
	}
	for _, change := range []func(*pb.Message){
		func(m *pb.Message) { m.Id = "x\x00y" },
		func(m *pb.Message) { m.Id = strings.Repeat("x", 65) },
		func(m *pb.Message) { m.Data = nil },
		func(m *pb.Message) { m.Data = make([]byte, 262145) },
		func(m *pb.Message) { m.Source = strings.Repeat("x", 16384) },
		func(m *pb.Message) { m.ProtoReflect().SetUnknown([]byte{0x78, 1}) },
	} {
		req := message("ref")
		change(req.Message)
		if _, err := f.b.Publish(f.ctx, "publisher", req); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid Publish = %v", err)
		}
	}
	private := message("ref")
	private.Message.Topic = "retry-mail"
	if _, err := f.b.Publish(f.ctx, "publisher", private); !errors.Is(err, ErrDenied) {
		t.Fatalf("private Topic = %v", err)
	}
	if len(f.db.logs) != 0 {
		t.Fatal("rejected request emitted a publication")
	}
	req := message(strings.Repeat("x", 64))
	req.Message.Data = make([]byte, 262144)
	if _, err := f.b.Publish(f.ctx, "publisher", req); err != nil {
		t.Fatalf("maximum message = %v", err)
	}
}

func TestPublishWindowIncludesMetadataAndSurvivesCollection(t *testing.T) {
	for _, collect := range []bool{false, true} {
		name := "before collection"
		if collect {
			name = "after collection"
		}
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			first := f.publish("one")
			if first.AdmittedAt != f.db.now || first.DedupExpiresAt-f.db.now != 604800000 {
				t.Fatalf("window = %v", first)
			}
			f.db.now = first.DedupExpiresAt - 1
			retry := message("one")
			retry.Message.Attributes = map[string]string{"locale": "ja", "template": "verify"}
			got, err := f.b.Publish(f.ctx, "publisher", retry)
			want := proto.CloneOf(first)
			want.Duplicate = true
			if err != nil || !proto.Equal(got, want) {
				t.Fatalf("duplicate = %v, %v", got, err)
			}
			retry.Message.CorrelationId = "changed"
			if _, err := f.b.Publish(f.ctx, "publisher", retry); !errors.Is(err, ErrUsed) {
				t.Fatalf("changed metadata = %v", err)
			}
			f.db.now++
			if collect {
				f.b.sweep(f.ctx)
			}
			second := f.publish("one")
			if second.PublicationId == first.PublicationId || second.AdmittedAt != first.DedupExpiresAt {
				t.Fatalf("reused ID = %v", second)
			}
			f.b.sweep(f.ctx)
			f.restart()
			f.db.now = first.AdmittedAt
			again, err := f.b.Publish(f.ctx, "publisher", message("one"))
			if err != nil || !again.GetDuplicate() || again.PublicationId != second.PublicationId || len(f.db.logs["jobs"]) != 2 {
				t.Fatalf("new slot lost after stale collection or clock rollback: %v, %v", again, err)
			}
			// Expiry never removes an older pending publication.
			f.bind("mail", normal)
			if d := f.pull("mail", normal).Delivery; d.PublicationId != first.PublicationId {
				t.Fatalf("old event = %v", d)
			}
		})
	}
}

func TestPublishAmbiguousDecision(t *testing.T) {
	f := newFixture(t)
	f.db.loseReply = true
	if _, err := f.b.Publish(f.ctx, "publisher", message("one")); err != nil && !errors.Is(err, storage.ErrUnknown) {
		t.Fatal(err)
	}
	f.restart()
	retry, err := f.b.Publish(f.ctx, "publisher", message("one"))
	if err != nil || !retry.GetDuplicate() || len(f.db.logs["jobs"]) != 1 {
		t.Fatalf("retry = %v, %v", retry, err)
	}
	f.db.fail = storage.ErrUnknown
	if _, err := f.b.Publish(f.ctx, "publisher", message("two")); !errors.Is(err, storage.ErrUnknown) || len(f.db.logs["jobs"]) != 1 {
		t.Fatalf("replayed unconfirmed write: %v", err)
	}
	f.db.now = math.MaxInt64
	if _, err := f.b.Publish(f.ctx, "publisher", message("overflow")); err == nil || len(f.db.logs["jobs"]) != 1 {
		t.Fatal("overflow published a message")
	}
}

func TestConcurrentPublishHasOneDecision(t *testing.T) {
	f := newFixture(t)
	const n = 4
	type result struct {
		resp *pb.PublishResponse
		err  error
	}
	results := make(chan result, n)
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			resp, err := f.b.Publish(f.ctx, "publisher", message("one"))
			results <- result{resp, err}
		})
	}
	wg.Wait()
	close(results)
	accepted := 0
	var id string
	for r := range results {
		if r.err != nil || r.resp.GetPublicationId() == "" || id != "" && id != r.resp.PublicationId {
			t.Fatalf("Publish = %v, %v", r.resp, r.err)
		}
		id = r.resp.PublicationId
		if !r.resp.Duplicate {
			accepted++
		}
	}
	if accepted != 1 || len(f.db.logs["jobs"]) != 1 {
		t.Fatalf("accepted %d messages", accepted)
	}
}

func TestBindingChecksFrameAndFanout(t *testing.T) {
	f := newFixture(t, "mail", "audit")
	p := f.publish("one")
	before, err := f.b.GetEvent(f.ctx, "publisher", eventByID(p.PublicationId))
	if err != nil || before.Origin != nil || len(before.Subscriptions) != 2 {
		t.Fatalf("pending = %v, %v", before, err)
	}
	scope := f.b.routes["mail"].lane(normal, 1)
	frame := f.db.logs["jobs"][0]
	for _, mutate := range []func(*storage.Frame){
		func(x *storage.Frame) { x.ID = nil },
		func(x *storage.Frame) { x.Key = "wrong" },
		func(x *storage.Frame) { x.Offset++ },
		func(x *storage.Frame) { x.Payload = []byte("corrupt") },
	} {
		bad := frame
		mutate(&bad)
		if _, err := f.b.bind(f.ctx, scope, bad); err == nil {
			t.Fatal("accepted malformed frame")
		}
	}
	f.bind("mail", normal)
	f.bind("mail", normal)
	f.bind("audit", normal)
	mail := f.pull("mail", normal)
	audit := f.pull("audit", normal)
	if !proto.Equal(mail.Delivery.Origin, audit.Delivery.Origin) || !bytes.Equal(mail.Delivery.Origin.EventId, frame.ID) ||
		mail.Delivery.DeliveryId == audit.Delivery.DeliveryId || bytes.Equal(mail.Receipt.AckToken, frame.Token) {
		t.Fatal("fan-out lost original identity or shared an attempt")
	}
	byEvent := &pb.GetEventRequest{Lookup: &pb.GetEventRequest_OriginalEventId{OriginalEventId: frame.ID}}
	got, err := f.b.GetEvent(f.ctx, "mail-reader", byEvent)
	if err != nil || got.PublicationId != p.PublicationId || len(got.Subscriptions) != 1 || got.Subscriptions[0].Subscription != "mail" {
		t.Fatalf("scoped original Event lookup = %v, %v", got, err)
	}
	f.ack(mail.Receipt)
	f.ack(audit.Receipt)
}

func TestPublishWaitsOnlyForItsBucket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		// Stall the first publisher after its clock read and cancel a
		// second one queued behind it. Another bucket remains available.
		release := make(chan struct{})
		key := "bucket/" + serial(uint64(hash(composite("jobs", "one"))[0]))
		f.b.store = &afterRead{Store: f.db, key: key, run: func() { <-release }}
		done := make(chan error, 1)
		go func() {
			_, err := f.b.Publish(f.ctx, "publisher", message("one"))
			done <- err
		}()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(f.ctx, time.Second)
		defer cancel()
		if _, err := f.b.Publish(ctx, "publisher", message("one")); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("queued Publish = %v", err)
		}
		f.publish("two")
		close(release)
		if err := <-done; err != nil || len(f.db.logs["jobs"]) != 2 {
			t.Fatalf("independent publications failed: %v", err)
		}
	})
}

func TestPublishChecksRemoteWinnerAndRetriesEnvelope(t *testing.T) {
	f := newFixture(t)
	other := f.b
	f.restart()
	key := "bucket/" + serial(uint64(hash(composite("jobs", "one"))[0]))
	var winner *pb.PublishResponse
	other.store = &afterRead{Store: f.db, key: key, run: func() {
		winner = f.publish("one")
	}}
	got, err := other.Publish(f.ctx, "publisher", message("one"))
	if err != nil || winner == nil || !got.GetDuplicate() || got.PublicationId != winner.PublicationId || len(f.db.logs["jobs"]) != 1 {
		t.Fatalf("different local publishers must honor the same KV decision: %v, %v", got, err)
	}

	// A new publication retried after a conflict must use a complete,
	// deterministically encoded envelope even after the first buffer was used.
	f.db.fail = storage.ErrConflict
	req := benchmarkMessage(256)
	accepted, err := other.Publish(f.ctx, "publisher", req)
	if err != nil || len(f.db.logs["jobs"]) != 2 {
		t.Fatalf("retry failed: %v", err)
	}
	want, err := wire.Marshal(&pb.Delivery{PublicationId: accepted.PublicationId, Message: req.Message})
	if err != nil || !bytes.Equal(want, f.db.logs["jobs"][1].Payload) {
		t.Fatal("retry changed wire payload")
	}
}

func TestNormalBindRequiresAbsentLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		p := f.publish("one")
		key := rowKey(p.PublicationId, "mail")
		f.db.rows[key] = storage.Record{Key: key, Revision: []byte("occupied"), Value: []byte("{}")}
		s := f.b.routes["mail"].lane(normal, 1)
		_, err := f.b.bind(f.ctx, s, f.db.logs["jobs"][0])
		if !errors.Is(err, storage.ErrConflict) || string(f.db.rows[key].Value) != "{}" || f.db.rows[laneKey(s)].Value != nil {
			t.Fatalf("normal bind overwrote an existing lifecycle: %v", err)
		}
	})
}

func TestLocalFanoutStillGuardsIndependentBindings(t *testing.T) {
	for _, slow := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := newFixture(t, "mail", "audit")
			id := f.publish("one").PublicationId
			frame := f.db.logs["jobs"][0]
			release := make(chan struct{})
			// Pause after the first Group sees an unassigned origin.
			f.b.store = &afterRead{Store: f.db, key: pk(id), run: func() { <-release }}
			bind := func(group string) <-chan error {
				done := make(chan error, 1)
				go func() {
					_, err := f.b.bind(f.ctx, f.b.routes[group].lane(normal, 1), frame)
					done <- err
				}()
				return done
			}
			start := time.Now()
			first := bind("mail")
			synctest.Wait()
			second := bind("audit")
			synctest.Wait()
			if len(second) != 0 {
				t.Fatal("second Group raced the initial origin write")
			}
			if slow {
				// The sibling must eventually progress on its own, forcing
				// the stalled writer to recheck after a real KV conflict.
				if err := <-second; err != nil || time.Since(start) != 200*time.Millisecond {
					t.Fatalf("slow binding fallback: %v after %v", err, time.Since(start))
				}
			}
			close(release)
			if err := <-first; err != nil {
				t.Fatal(err)
			}
			if !slow {
				if err := <-second; err != nil || time.Since(start) != 0 {
					t.Fatalf("unnecessary conflict backoff: %v after %v", err, time.Since(start))
				}
			}
			if _, ok := f.b.binding.Load(id); ok {
				t.Fatal("binding signal retained after completion")
			}
			if !proto.Equal(f.pull("mail", normal).Delivery.Origin, f.pull("audit", normal).Delivery.Origin) {
				t.Fatal("different origins after concurrent bind")
			}
		})
	}
}

func TestPublishConflictCanRestageAfterRollback(t *testing.T) {
	f := newFixture(t)
	req := message("clock-race")
	req.Message.NotBefore = f.db.now
	f.db.fail = storage.ErrConflict
	// Initially due, then no longer due when the guarded write is retried.
	now := f.db.now
	f.b.now = func() int64 { observed := now; now--; return observed }
	accepted, err := f.b.Publish(f.ctx, "publisher", req)
	if err != nil || len(f.db.logs["jobs"]) != 0 {
		t.Fatalf("restaging after conflict: %v", err)
	}
	raw, err := wire.Marshal(req.Message)
	if err != nil || !bytes.Equal(f.db.rows[stagedKey(accepted.PublicationId)].Value, raw) {
		t.Fatal("failed immediate attempt overwrote scheduled body")
	}
	f.restart()
	f.b.sweep(f.ctx)
	if len(f.db.logs["jobs"]) != 1 {
		t.Fatal("scheduled publication was not released exactly once")
	}
	f.bind("mail", normal)
}
