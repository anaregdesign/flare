package broker

import (
	"context"
	"errors"
	"strings"
	"testing"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

func TestObservedHistoryExpirySurvivesRollback(t *testing.T) {
	for _, action := range []string{"continuation", "lookup", "ack", "extend", "sweep"} {
		t.Run(action, func(t *testing.T) {
			f := newFixture(t, "mail", "audit")
			id := f.publish("expiry").PublicationId
			f.bind("mail", normal)
			p := f.pull("mail", normal)
			f.ack(p.Receipt)
			req := &pb.ListDeliveryHistoryRequest{PublicationId: id, Subscription: "mail", PageSize: 1}
			first, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
			if err != nil || first.GetNextPageToken() == "" {
				t.Fatal(first, err)
			}
			req.PageToken = first.NextPageToken
			f.db.now += retention - 1
			f.b.sweep(f.ctx) // Drain dedup before the history timer is due.
			// Roll back between observing expiry and committing the tombstone.
			observed := false
			f.b.now = func() int64 {
				if !observed {
					observed = true
					return f.db.now + 1
				}
				return f.db.now
			}
			f.db.fail = storage.ErrConflict
			want := ErrMissing
			switch action {
			case "lookup":
				_, err = f.b.GetEvent(f.ctx, "mail-reader", eventByID(id))
			case "ack":
				_, err = f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: p.Receipt})
			case "extend":
				_, err = f.b.ExtendLease(f.ctx, "mail-worker", &pb.ExtendLeaseRequest{Receipt: p.Receipt, Deadline: p.Delivery.Deadline})
			case "continuation":
				_, err = f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
				want = ErrStale
			case "sweep":
				f.b.sweep(f.ctx)
				want = nil
			}
			if !errors.Is(err, want) {
				t.Fatalf("initial result %v, want %v", err, want)
			}
			f.restart()
			if _, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req); !errors.Is(err, ErrStale) {
				t.Fatalf("continuation after rollback: %v", err)
			}
			if _, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: p.Receipt}); !errors.Is(err, ErrMissing) {
				t.Fatalf("saved decision after rollback: %v", err)
			}
			if _, err := f.b.GetEvent(f.ctx, "mail-reader", eventByID(id)); !errors.Is(err, ErrMissing) {
				t.Fatalf("lookup after rollback: %v", err)
			}
			f.bind("audit", normal)
			f.ack(f.pull("audit", normal).Receipt)
		})
	}
}

// Interrupt an archive read either before its first row or between two short
// Store scans. One sweep can erase the complete archive after logical GC.
type purgeOnScan struct {
	storage.Store
	after int
	run   func()
}

func (s *purgeOnScan) Scan(ctx context.Context, prefix, after string, limit int) ([]storage.Record, error) {
	if strings.HasPrefix(prefix, "archive/") {
		if s.after == 0 {
			s.run()
		}
		s.after--
		limit = 1
	}
	return s.Store.Scan(ctx, prefix, after, limit)
}

func TestPinnedHistoryConcurrentPurge(t *testing.T) {
	for _, during := range []bool{false, true} {
		f := newFixture(t)
		id := f.publish("gc").PublicationId
		f.bind("mail", normal)
		if during {
			f.db.now = f.failPull(f.pull("mail", normal))
		}
		f.ack(f.pull("mail", normal).Receipt)
		req := &pb.ListDeliveryHistoryRequest{PublicationId: id, Subscription: "mail", PageSize: 1}
		first, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
		if err != nil || first.GetNextPageToken() == "" {
			t.Fatal(first, err)
		}
		req.PageToken = first.NextPageToken
		req.PageSize = 2
		f.db.now += retention - 1
		before, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
		if err != nil || len(before.Records) == 0 || before.Records[0].Revision != 2 || (before.NextPageToken != "") != during {
			t.Fatal(before, err)
		}
		gc := f.b
		f.restart()
		store := &purgeOnScan{Store: f.db, run: func() { f.db.now++; gc.sweep(f.ctx) }}
		if during {
			store.after = 1
		}
		f.b.store = store
		page, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
		if !errors.Is(err, ErrStale) || page != nil {
			t.Fatalf("during=%v, truncated history: %v, %v", during, page, err)
		}
	}
}

func TestHistoryCleanupRacesSweep(t *testing.T) {
	f := newFixture(t)
	id := f.publish("competing").PublicationId
	f.bind("mail", normal)
	f.ack(f.pull("mail", normal).Receipt)
	f.db.now += retention
	gc := f.b
	f.restart()
	f.b.store = &afterRead{Store: f.db, key: pk(id), run: func() { gc.sweep(f.ctx) }}
	if _, err := f.b.visible(f.ctx, id, "mail"); !errors.Is(err, ErrMissing) {
		t.Fatalf("concurrent removal: %v", err)
	}
}

func TestLiveHistoryGapFailsClosed(t *testing.T) {
	f := newFixture(t)
	id := f.publish("gap").PublicationId
	f.bind("mail", normal)
	f.ack(f.pull("mail", normal).Receipt)
	delete(f.db.rows, historyPrefix(id, "mail")+"h/"+serial(1))
	got, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", &pb.ListDeliveryHistoryRequest{PublicationId: id, Subscription: "mail"})
	if got != nil || !errors.Is(err, errInvariant) {
		t.Fatalf("missing revision: %v, %v", got, err)
	}
}

func TestScheduledHistoryExpirySurvivesRollback(t *testing.T) {
	for _, sweep := range []bool{false, true} {
		f := newFixture(t)
		_, id := f.schedule("scheduled", f.db.now+1, 0)
		req := &pb.CancelScheduledRequest{PublicationId: id}
		if _, err := f.b.CancelScheduled(f.ctx, "publisher", req); err != nil {
			t.Fatal(err)
		}
		f.db.now += retention - 1
		f.b.sweep(f.ctx)
		f.db.fail = storage.ErrConflict
		first := true
		f.b.now = func() int64 {
			if first {
				first = false
				return f.db.now + 1
			}
			return f.db.now
		}
		if sweep {
			f.b.sweep(f.ctx)
		} else if _, err := f.b.CancelScheduled(f.ctx, "publisher", req); !errors.Is(err, ErrMissing) {
			t.Fatalf("expired cancellation: %v", err)
		}
		f.restart()
		if _, err := f.b.GetEvent(f.ctx, "publisher", eventByID(id)); !errors.Is(err, ErrMissing) {
			t.Fatalf("restored scheduled history, sweep %t: %v", sweep, err)
		}
	}
}
