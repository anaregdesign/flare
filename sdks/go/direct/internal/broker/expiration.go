package broker

import (
	"bytes"
	"context"
	"math"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Require the exact protected physical head for any guarded decision.
func (x *lifecycle) head(tx *transaction, r route) (*cursor, error) {
	c, err := cursorFor(tx, r.lane(x.Lane, x.Partition))
	if err != nil {
		return nil, err
	}
	if c.ID != x.ID || c.Next != x.Offset || !bytes.Equal(c.Transport, x.Transport) {
		return nil, storage.ErrConflict
	}
	return c, nil
}

func (x *lifecycle) advance(tx *transaction, r route, c *cursor) error {
	if c.Next == math.MaxUint64 {
		return errInvariant
	}
	if x.TTL != 0 {
		tx.remove(dueKey("ttl", x.TTL, ref(x.ID, x.Group)))
	}
	c.Next++
	c.ID, c.Transport = "", nil
	tx.put(laneKey(r.lane(x.Lane, x.Partition)), c)
	return nil
}

// No active reservation exists here. A retry may already have a failure
// record. Expiration is a separate disposition, never a second close.
func (x *lifecycle) expireIdle(tx *transaction, r route, c *cursor, now int64) error {
	if (x.State != ready && x.State != waiting) || !x.elapsed(now) {
		return errInvariant
	}
	if x.Due != 0 {
		tx.remove(dueKey("retry", x.Due, ref(x.ID, x.Group)))
	}
	x.Clock, x.State, x.Due = now, ttlExpired, 0
	if err := x.finish(tx); err != nil {
		return err
	}
	if err := x.advance(tx, r, c); err != nil {
		return err
	}
	h := x.record(r)
	h.DeliveryId, h.ReservedAt, h.Deadline = "", 0, 0
	h.FinishedAt, h.SettledNext, h.ReasonCode = now, c.Next, pb.Reason_REASON_TTL_EXPIRED
	x.append(tx, h)
	tx.put(rowKey(x.ID, x.Group), x)
	return nil
}

// Active attempts have a lease timer capped by TTL. Rechecking the row on
// each retry keeps a stale TTL scan from releasing their shared capacity.
func (b *Broker) expireHead(ctx context.Context, job workRef, observed int64) error {
	r, ok := b.routes[job.Group]
	if !ok {
		return errInvariant
	}
	var settled *lifecycle
	err := b.update(ctx, func(tx *transaction) error {
		settled = nil
		x, err := read[lifecycle](tx, rowKey(job.ID, job.Group))
		if err != nil || x == nil {
			return err
		}
		observed = max(observed, x.Clock, b.now())
		if (x.State != ready && x.State != waiting) || !x.elapsed(observed) {
			return nil
		}
		c, err := x.head(tx, r)
		if err != nil {
			return err
		}
		settled = x
		return x.expireIdle(tx, r, c, observed)
	})
	if err == nil && settled != nil {
		b.notifyElapsed(r, settled.Lane, settled.Partition)
	}
	return err
}

func (b *Broker) notifyElapsed(r route, l pb.Lane, p uint32) {
	b.signal(r.lane(l, p))
	if b.metrics != nil {
		b.metrics.settlements.WithLabelValues(r.group, laneLabel(l), ttlExpired.String(), pb.Reason_REASON_TTL_EXPIRED.String()).Inc()
	}
}
