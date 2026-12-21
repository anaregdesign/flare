package broker

import (
	"errors"
	"testing"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

func TestLeaseExtensionReindexesOnce(t *testing.T) {
	f := newFixture(t)
	id := f.publish("extend").PublicationId
	f.bind("mail", normal)
	claim := f.pull("mail", normal)
	old := claim.Delivery.Deadline
	rows, err := f.db.Scan(f.ctx, "lease/", "", 1)
	if err != nil || len(rows) != 1 {
		t.Fatal("missing original lease timer")
	}
	req := &pb.ExtendLeaseRequest{Receipt: claim.Receipt, Deadline: f.db.now + maxPullLease}
	if _, err = f.b.ExtendLease(f.ctx, "mail-reader", req); !errors.Is(err, ErrDenied) {
		t.Fatalf("reader extension %v", err)
	}
	forged := proto.CloneOf(req)
	forged.Receipt.AckToken[0] ^= 1
	if _, err = f.b.ExtendLease(f.ctx, "mail-worker", forged); !errors.Is(err, ErrStale) {
		t.Fatalf("wrong owner %v", err)
	}
	req.Deadline++
	if _, err = f.b.ExtendLease(f.ctx, "mail-worker", req); !errors.Is(err, ErrInvalid) {
		t.Fatalf("too long %v", err)
	}
	req.Deadline--
	f.db.loseReply = true
	if _, err = f.b.ExtendLease(f.ctx, "mail-worker", req); !errors.Is(err, storage.ErrUnknown) {
		t.Fatalf("lost reply %v", err)
	}
	f.restart()
	for _, target := range []int64{req.Deadline, old, old - 1} {
		result, err := f.b.ExtendLease(f.ctx, "mail-worker", &pb.ExtendLeaseRequest{Receipt: req.Receipt, Deadline: target})
		if err != nil || result.Deadline != req.Deadline {
			t.Fatalf("replay = %v, %v", result, err)
		}
	}
	current, err := f.db.Scan(f.ctx, "lease/", "", 2)
	if err != nil || len(current) != 1 || current[0].Key != dueKey("lease", req.Deadline, ref(id, "mail")) {
		t.Fatalf("new timer = %v (%v)", current, err)
	}
	f.db.now = old
	if err = f.b.maintain(f.ctx, "lease", rows[0], f.db.now); err != nil {
		t.Fatal(err)
	}
	f.b.sweep(f.ctx)
	f.ack(req.Receipt)
	if _, err = f.b.ExtendLease(f.ctx, "mail-worker", req); !errors.Is(err, ErrStale) {
		t.Fatalf("resurrected %v", err)
	}
	h := f.history(id)
	if len(h) != 3 || !h[1].LeaseExtended || h[1].DeliveryId != h[0].DeliveryId || h[1].ReservedAt != h[0].ReservedAt || h[2].Deadline != req.Deadline || h[2].Attempt != 1 {
		t.Fatalf("history = %v", h)
	}
}

func TestExtensionRejectsTTLOverrunAndExpiredOwner(t *testing.T) {
	f := newFixture(t)
	end := f.db.now + lease + 5000
	id := f.publishUntil("short", end)
	f.bind("mail", normal)
	p := f.pull("mail", normal)
	req := &pb.ExtendLeaseRequest{Receipt: p.Receipt, Deadline: end + 1}
	if _, err := f.b.ExtendLease(f.ctx, "mail-worker", req); !errors.Is(err, ErrInvalid) {
		t.Fatalf("exceeded TTL %v", err)
	}
	req.Deadline = end
	f.db.now = p.Delivery.Deadline
	if _, err := f.b.ExtendLease(f.ctx, "mail-worker", req); !errors.Is(err, ErrStale) {
		t.Fatalf("lease equality %v", err)
	}
	f.db.now--
	if _, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: p.Receipt}); !errors.Is(err, ErrStale) {
		t.Fatalf("ack after observed expiry %v", err)
	}
	f.db.now = end
	f.b.sweep(f.ctx)
	if got := f.history(id); len(got) != 2 || got[1].Outcome != ttlExpired {
		t.Fatalf("TTL result = %v", got)
	}
}

func TestOldExpiryObservationRacesRenewal(t *testing.T) {
	f := newFixture(t)
	id := f.publish("old-index").PublicationId
	f.bind("mail", normal)
	p := f.pull("mail", normal)
	old := p.Delivery.Deadline
	rows, _ := f.db.Scan(f.ctx, "lease/", "", 1)
	f.b.store = &afterRead{Store: f.db, key: rowKey(id, "mail"), run: func() {
		// Simulate a valid renewal committing after a maintenance read. The
		// old timer worker resumes only when even the new deadline has passed.
		if _, err := f.b.ExtendLease(f.ctx, "mail-worker", &pb.ExtendLeaseRequest{Receipt: p.Receipt, Deadline: old + 1000}); err != nil {
			t.Fatal(err)
		}
		f.db.now = old + 1000
	}}
	err := f.b.maintain(f.ctx, "lease", rows[0], f.db.now)
	if !errors.Is(err, ErrStale) || len(f.history(id)) != 2 {
		t.Fatalf("old timer closed renewed lease: %v", err)
	}
	f.b.sweep(f.ctx)
	if rows := f.history(id); len(rows) != 3 || rows[2].ReasonCode != pb.Reason_REASON_LEASE_EXPIRED {
		t.Fatalf("current timer = %v", rows)
	}
}

func TestExpiredHistoryObservedByExtendLease(t *testing.T) {
	f := newFixture(t)
	f.publish("collect")
	f.bind("mail", normal)
	p := f.pull("mail", normal)
	f.ack(p.Receipt)
	f.db.now += retention
	_, err := f.b.ExtendLease(f.ctx, "mail-worker", &pb.ExtendLeaseRequest{Receipt: p.Receipt, Deadline: p.Delivery.Deadline})
	if !errors.Is(err, ErrMissing) {
		t.Fatalf("expired history %v", err)
	}
	f.db.now--
	if _, err = f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: p.Receipt}); !errors.Is(err, ErrMissing) {
		t.Fatalf("rollback revived a collected Ack %v", err)
	}
}
