package broker

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Count logical Store work per broker call, excluding fixture setup. These
// counts describe the Whistle / Store boundary, not disk operations or RPCs.
type benchmarkStore struct {
	*memoryStore
	gets, scans, inspects, applies, writes int
	getBytes                               int64
}

func (s *benchmarkStore) Get(ctx context.Context, key string) (storage.Record, error) {
	s.gets++
	r, err := s.memoryStore.Get(ctx, key)
	s.getBytes += int64(len(r.Value))
	return r, err
}

func (s *benchmarkStore) Scan(ctx context.Context, prefix, after string, limit int) ([]storage.Record, error) {
	s.scans++
	return s.memoryStore.Scan(ctx, prefix, after, limit)
}

func (s *benchmarkStore) Inspect(ctx context.Context, scope storage.Scope) (storage.Progress, error) {
	s.inspects++
	return s.memoryStore.Inspect(ctx, scope)
}

func (s *benchmarkStore) Apply(ctx context.Context, change storage.Change) error {
	s.applies++
	s.writes += len(change.Writes)
	return s.memoryStore.Apply(ctx, change)
}

// Reuse immutable Record and Frame bytes. The fixture replaces whole records
// and appends frames, so clip log capacity to protect the initial snapshot.
func snapshot(db *memoryStore) *memoryStore {
	copy := &memoryStore{
		rows: maps.Clone(db.rows), revision: db.revision, logs: maps.Clone(db.logs),
		next: maps.Clone(db.next), incarnation: db.incarnation, now: db.now,
	}
	for topic, frames := range copy.logs {
		copy.logs[topic] = slices.Clip(frames)
	}
	return copy
}

type workload int

const (
	stable workload = iota // reads and exact replays
	fresh                  // each call must see the original pre-decision state
)

// No workers run. Batch fresh snapshots outside the timer to bound fixture
// memory independently of b.N and avoid stopping the timer for every call.
func measureRPC(b *testing.B, f *fixture, state workload, call func() (bool, error)) {
	b.Helper()
	b.ReportAllocs()
	s := &benchmarkStore{memoryStore: f.db}
	f.b.store = s
	defer func() { f.b.store = f.db }()
	var batch [32]*memoryStore
	next := len(batch)
	for b.Loop() {
		if state == fresh {
			if next == len(batch) {
				b.StopTimer()
				for i := range batch {
					batch[i] = snapshot(f.db)
				}
				next = 0
				b.StartTimer()
			}
			s.memoryStore = batch[next]
			next++
		}
		if ok, err := call(); err != nil || !ok {
			b.Fatalf("unexpected broker result, error = %v", err)
		}
	}
	for unit, count := range map[string]int{
		"get/op": s.gets, "scan/op": s.scans, "inspect/op": s.inspects,
		"apply/op": s.applies, "write-keys/op": s.writes,
	} {
		if count > 0 {
			b.ReportMetric(float64(count)/float64(b.N), unit)
		}
	}
	if s.gets > 0 {
		b.ReportMetric(float64(s.getBytes)/float64(b.N), "get-bytes/op")
	}
}

func benchmarkDecision(b *testing.B, f *fixture, call func() (bool, error)) {
	b.Run("commit", func(b *testing.B) { measureRPC(b, f, fresh, call) })
	if ok, err := call(); err != nil || !ok {
		b.Fatalf("cannot prepare saved decision, error = %v", err)
	}
	b.Run("replay", func(b *testing.B) { measureRPC(b, f, stable, call) })
}

func benchmarkMessage(kib int) *pb.PublishRequest {
	req := message("event")
	req.Message.Data = make([]byte, kib<<10)
	return req
}

func benchmarkPublish(b *testing.B, f *fixture, req *pb.PublishRequest) *pb.PublishResponse {
	b.Helper()
	resp, err := f.b.Publish(f.ctx, "publisher", req)
	if err != nil || resp.GetPublicationId() == "" || resp.Duplicate {
		b.Fatalf("cannot prepare publication, error = %v", err)
	}
	return resp
}

func BenchmarkBroker(b *testing.B) {
	for _, kib := range []int{1, 256} {
		size := fmt.Sprintf("%dKiB", kib)
		b.Run("Publish/"+size, func(b *testing.B) {
			f, req := newFixture(b), benchmarkMessage(kib)
			b.Run("new", func(b *testing.B) {
				measureRPC(b, f, fresh, func() (bool, error) {
					got, err := f.b.Publish(f.ctx, "publisher", req)
					return got.GetPublicationId() != "" && !got.Duplicate, err
				})
			})
			p := benchmarkPublish(b, f, req)
			b.Run("duplicate", func(b *testing.B) {
				measureRPC(b, f, stable, func() (bool, error) {
					got, err := f.b.Publish(f.ctx, "publisher", req)
					return got.GetDuplicate() && got.PublicationId == p.PublicationId, err
				})
			})
		})
		b.Run("Pull/"+size, func(b *testing.B) {
			f := newFixture(b)
			p := benchmarkPublish(b, f, benchmarkMessage(kib))
			f.bind("mail", normal)
			req := &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "consumer"}
			measureRPC(b, f, fresh, func() (bool, error) {
				got, err := f.b.Pull(f.ctx, "mail-worker", req)
				return got.GetDelivery().GetPublicationId() == p.PublicationId &&
					got.Delivery.Attempt == 1 && len(got.GetReceipt().GetAckToken()) == 32 &&
					len(got.Delivery.GetMessage().GetData()) == kib<<10, err
			})
		})
		b.Run("Ack/"+size, func(b *testing.B) {
			f := newFixture(b)
			benchmarkPublish(b, f, benchmarkMessage(kib))
			f.bind("mail", normal)
			req := &pb.AckRequest{Receipt: f.pull("mail", normal).Receipt}
			benchmarkDecision(b, f, func() (bool, error) {
				got, err := f.b.Ack(f.ctx, "mail-worker", req)
				return got.GetDisposition() == acknowledged && got.SettledNext == 1, err
			})
		})
		b.Run("GetDeadLetter/"+size, func(b *testing.B) {
			f := newFixture(b)
			benchmarkPublish(b, f, benchmarkMessage(kib))
			dl := f.deadLetter(normal)
			for _, include := range []bool{false, true} {
				b.Run(fmt.Sprintf("payload=%t", include), func(b *testing.B) {
					req := &pb.GetDeadLetterRequest{DeadLetterId: dl.DeadLetterId, IncludePayload: include}
					measureRPC(b, f, stable, func() (bool, error) {
						got, err := f.b.GetDeadLetter(f.ctx, "mail-operator", req)
						return got.GetDeadLetter().GetState() == held && (got.Message != nil) == include &&
							(!include || len(got.Message.Data) == kib<<10), err
					})
				})
			}
		})
		b.Run("Redrive/"+size, func(b *testing.B) {
			f := newFixture(b)
			benchmarkPublish(b, f, benchmarkMessage(kib))
			req := redriveRequest(f.deadLetter(normal))
			benchmarkDecision(b, f, func() (bool, error) {
				got, err := f.b.Redrive(f.ctx, "mail-operator", req)
				return got.GetAction().GetOutcome() == queued && got.Cycle == 1, err
			})
		})
	}
	b.Run("Publish/key=64", func(b *testing.B) {
		f, req := newFixture(b), benchmarkMessage(1)
		req.Message.Id = strings.Repeat("a", 64)
		measureRPC(b, f, fresh, func() (bool, error) {
			got, err := f.b.Publish(f.ctx, "publisher", req)
			return got.GetId() == req.Message.Id && !got.Duplicate, err
		})
	})
	for _, attempt := range []int{1, 5} {
		b.Run(fmt.Sprintf("Nack/attempt=%d", attempt), func(b *testing.B) {
			f := newFixture(b)
			f.publish("event")
			f.bind("mail", normal)
			req := &pb.NackRequest{ReasonCode: pb.Reason_REASON_RETRY_REQUESTED}
			for i := 1; i < attempt; i++ {
				req.Receipt = f.pull("mail", normal).Receipt
				got, err := f.b.Nack(f.ctx, "mail-worker", req)
				if err != nil || got.GetDisposition() != waiting {
					b.Fatalf("cannot prepare retry, error = %v", err)
				}
				f.db.now = got.RetryAt
			}
			req.Receipt = f.pull("mail", normal).Receipt
			benchmarkDecision(b, f, func() (bool, error) {
				got, err := f.b.Nack(f.ctx, "mail-worker", req)
				if attempt == 5 {
					return got.GetDisposition() == held && got.DeadLetterId != "" && got.SettledNext == 1, err
				}
				return got.GetDisposition() == waiting && got.RetryAt == f.db.now+1000, err
			})
		})
	}
	b.Run("Discard", func(b *testing.B) {
		f := newFixture(b)
		f.publish("event")
		req := discardRequest(f.deadLetter(normal))
		benchmarkDecision(b, f, func() (bool, error) {
			got, err := f.b.Discard(f.ctx, "mail-operator", req)
			return got.GetAction().GetOutcome() == discarded && got.Cycle == 0, err
		})
	})
	b.Run("GetProgress", benchmarkProgress)
	b.Run("GetEvent", benchmarkEvent)
	b.Run("ListDeliveryHistory", benchmarkHistory)
	b.Run("ListDeadLetters", benchmarkDeadLetters)
}

func benchmarkProgress(b *testing.B) {
	f := newFixture(b)
	f.publish("event")
	f.bind("mail", normal)
	receipt := f.pull("mail", normal).Receipt
	req := &pb.GetProgressRequest{Subscription: "mail", Lane: normal, Partition: 1}
	b.Run("active", func(b *testing.B) {
		measureRPC(b, f, stable, func() (bool, error) {
			got, err := f.b.GetProgress(f.ctx, "publisher", req)
			return got.GetActiveAttempt() == 1 && got.Backlog == 1, err
		})
	})
	f.ack(receipt)
	b.Run("cleanup-lag", func(b *testing.B) {
		measureRPC(b, f, stable, func() (bool, error) {
			got, err := f.b.GetProgress(f.ctx, "publisher", req)
			return got.GetCleanupLag() == 1 && got.Backlog == 0, err
		})
	})
}

func benchmarkEvent(b *testing.B) {
	for _, n := range []int{1, 16, 48} {
		b.Run(fmt.Sprintf("subscriptions=%d", n), func(b *testing.B) {
			groups := make([]string, n)
			for i := range groups {
				groups[i] = fmt.Sprintf("group-%02d", i)
			}
			f := newFixture(b, groups...)
			p := f.publish("event")
			lookup := func(name string, req *pb.GetEventRequest, state pb.State) {
				b.Run(name, func(b *testing.B) {
					measureRPC(b, f, stable, func() (bool, error) {
						got, err := f.b.GetEvent(f.ctx, "publisher", req)
						return got.GetPublicationId() == p.PublicationId && len(got.Subscriptions) == n &&
							got.Subscriptions[n-1].State == state, err
					})
				})
			}
			lookup("pending", eventByID(p.PublicationId), pb.State_STATE_AWAITING_RELAY)
			for _, group := range groups {
				f.bind(group, normal)
			}
			lookup("bound", eventByID(p.PublicationId), ready)
			lookup("original", &pb.GetEventRequest{Lookup: &pb.GetEventRequest_OriginalEventId{OriginalEventId: f.db.logs["jobs"][0].ID}}, ready)
		})
	}
}

func benchmarkHistory(b *testing.B) {
	f := newFixture(b)
	p := f.publish("event")
	dl := f.deadLetter(normal)
	// Five attempts and eight redrive cycles produce 10 + 8*12 = 106 records.
	for range 8 {
		if _, err := f.b.Redrive(f.ctx, "mail-operator", redriveRequest(dl)); err != nil {
			b.Fatal(err)
		}
		dl = f.deadLetter(redrive)
	}
	for _, size := range []uint32{1, 10, 100} {
		b.Run(fmt.Sprintf("page=%d", size), func(b *testing.B) {
			req := &pb.ListDeliveryHistoryRequest{PublicationId: p.PublicationId, Subscription: "mail", PageSize: size}
			measureRPC(b, f, stable, func() (bool, error) {
				got, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
				return len(got.GetRecords()) == int(size) && got.NextPageToken != "" && got.Records[size-1].Revision == uint64(size), err
			})
		})
	}
}

func benchmarkDeadLetters(b *testing.B) {
	f := newFixture(b)
	for i := range 101 {
		f.publish(strconv.Itoa(i))
		f.deadLetter(normal)
	}
	for _, size := range []uint32{1, 10, 100} {
		b.Run(fmt.Sprintf("page=%d", size), func(b *testing.B) {
			req := &pb.ListDeadLettersRequest{Subscription: "mail", PageSize: size}
			measureRPC(b, f, stable, func() (bool, error) {
				got, err := f.b.ListDeadLetters(f.ctx, "mail-operator", req)
				return len(got.GetDeadLetters()) == int(size) && got.NextPageToken != "", err
			})
		})
	}
}
