package broker

import (
	"context"
	"crypto/subtle"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
)

const maxPullLease = int64(5 * time.Minute / time.Millisecond)

// ExtendLease changes only the timer and the audit history. Retrying an
// absolute target after a lost reply cannot grant extra time.
func (b *Broker) ExtendLease(ctx context.Context, caller string, req *pb.ExtendLeaseRequest) (*pb.ExtendLeaseResponse, error) {
	rec := req.GetReceipt()
	r, err := b.pullOwner(caller, rec)
	if err != nil {
		return nil, err
	}
	if req.Deadline <= 0 {
		return nil, ErrInvalid
	}
	proof := receiptHash(rec)
	key := rowKey(rec.PublicationId, r.group)
	var result *pb.ExtendLeaseResponse
	err = b.update(ctx, func(tx *transaction) error {
		result = nil
		x, err := read[lifecycle](tx, key)
		if err != nil {
			return err
		}
		if x == nil {
			return ErrMissing
		}
		now := max(x.Clock, b.now())
		if x.Expires != 0 && now >= x.Expires {
			return historyExpired(now)
		}
		if x.State != active || x.Cycle != rec.Cycle || x.Delivery != rec.DeliveryId || subtle.ConstantTimeCompare(x.Verifier, proof) != 1 {
			return ErrStale
		}
		if now >= x.Deadline {
			x.noteExpiry(tx, now)
			return nil
		}
		if req.Deadline-x.Reserved > maxPullLease || x.TTL != 0 && req.Deadline > x.TTL {
			return ErrInvalid
		}
		result = &pb.ExtendLeaseResponse{Deadline: max(req.Deadline, x.Deadline)}
		if req.Deadline <= x.Deadline {
			return nil
		}
		if _, err = x.head(tx, r); err != nil {
			return err
		}
		suffix := ref(x.ID, x.Group)
		tx.remove(dueKey("lease", x.Deadline, suffix))
		x.Clock, x.Deadline = now, req.Deadline
		tx.put(dueKey("lease", x.Deadline, suffix), workRef{x.ID, x.Group})
		h := x.record(r)
		h.LeaseExtended = true
		x.append(tx, h)
		tx.put(key, x)
		return nil
	})
	if observed, expired := err.(historyExpired); expired {
		return nil, b.expire(ctx, rec.PublicationId, r.group, int64(observed))
	}
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, ErrStale
	}
	return result, nil
}

// An authenticated caller has observed an expired lease. Until the sweep
// closes it, a clock rollback must never make the same receipt usable again.
func (x *lifecycle) noteExpiry(tx *transaction, now int64) {
	if x.Clock < x.Deadline {
		x.Clock = now
		tx.put(rowKey(x.ID, x.Group), x)
	}
}
