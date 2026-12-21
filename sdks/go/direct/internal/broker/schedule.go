package broker

import (
	"bytes"
	"context"

	"github.com/anaregdesign/hitch/sdk"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"google.golang.org/protobuf/proto"
)

// A lookup observes the current admission decision, never an older
// publication that still owns pending work after the producer ID was reused.
func (b *Broker) LookupPublish(ctx context.Context, caller string, req *pb.LookupPublishRequest) (*pb.PublishResponse, error) {
	topic, id := req.GetTopic(), req.GetId()
	if !sdk.ValidKeyspace(topic) || !sdk.ValidKeyspace(id) {
		return nil, ErrInvalid
	}
	if b.auth(caller).publishers[topic].publisher != topic {
		return nil, ErrDenied
	}
	_, bucketKey, slotKey := publicationKeys(topic, id)
	var result *pb.PublishResponse
	err := b.update(ctx, func(tx *transaction) error {
		result = nil
		e, err := read[slot](tx, slotKey)
		if err != nil || e == nil {
			return err
		}
		clock, err := read[bucket](tx, bucketKey)
		if err != nil {
			return err
		}
		if clock == nil {
			return errInvariant
		}
		now := max(clock.Clock, b.now())
		if now < e.Expires {
			result = e.response(topic, id, true)
		} else if clock.Clock < e.Expires {
			// Persist the first observation of expiry before returning NOT_FOUND.
			clock.Clock = now
			tx.put(bucketKey, clock)
		} else {
			// The producer ID may have been reused between the two reads.
			_, err = tx.get(slotKey)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, ErrMissing
	}
	return result, nil
}

func stagedKey(id string) string { return "staged/" + id }

type scheduleAction uint8

const (
	inspectSchedule scheduleAction = iota
	cancelSchedule
	sweepSchedule
)

func (b *Broker) CancelScheduled(ctx context.Context, caller string, req *pb.CancelScheduledRequest) (*pb.CancelScheduledResponse, error) {
	a := b.auth(caller)
	if len(a.publishers) == 0 {
		return nil, ErrDenied
	}
	id := req.GetPublicationId()
	if !validID(id) {
		return nil, ErrInvalid
	}
	d, err := b.publication(ctx, id, a, cancelSchedule, 0)
	if err != nil {
		return nil, err
	}
	if d.Schedule != pb.State_STATE_CANCELED {
		return nil, ErrStale
	}
	return &pb.CancelScheduledResponse{PublicationId: id, State: d.Schedule, CanceledAt: d.CanceledAt, Actor: d.CanceledBy}, nil
}

// All pre-release decisions serialize on the same descriptor. A pending
// expiry observed during a read must become durable before returning it.
func (b *Broker) publication(ctx context.Context, id string, a grants, op scheduleAction, now int64) (*descriptor, error) {
	var result *descriptor
	err := b.update(ctx, func(tx *transaction) error {
		d, err := read[descriptor](tx, pk(id))
		if err != nil {
			return err
		}
		result = d
		if d == nil {
			return nil
		}
		if op != sweepSchedule && a.publishers[d.Topic].publisher != d.Topic && (op == cancelSchedule || !a.canReadAny(d.Groups)) {
			return ErrDenied
		}
		if d.Schedule == pb.State_STATE_AWAITING_RELAY {
			return nil // Per-Subscription lifecycles own retention after release.
		}
		now = max(now, d.Admitted, b.now())
		switch d.Schedule {
		case pb.State_STATE_CANCELED, ttlExpired:
			if now >= d.HistoryEnd {
				tx.remove(pk(id))
				tx.remove(dueKey("schedule-gc", d.HistoryEnd, id))
				result = nil
			}
			return nil
		case pb.State_STATE_SCHEDULED:
			expire := d.TTL != 0 && now >= d.TTL
			release := op == sweepSchedule && now >= d.NotBefore
			if expire || release || op == cancelSchedule {
				return b.resolveSchedule(tx, id, d, op, &now)
			}
			return nil
		default:
			return errInvariant
		}
	})
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, ErrMissing
	}
	return result, nil
}

func (b *Broker) resolveSchedule(tx *transaction, id string, d *descriptor, op scheduleAction, observed *int64) error {
	key := dueKey("schedule", d.NotBefore, id)
	due, err := read[string](tx, key)
	if err != nil {
		return err
	}
	body, err := tx.get(stagedKey(id))
	if err != nil {
		return err
	}
	if due == nil || *due != id || body == nil || !bytes.Equal(hash(body), d.Digest) {
		// A competing release, cancellation or expiry removes both keys.
		if _, err = tx.get(pk(id)); err != nil {
			return err
		}
		return errInvariant
	}
	// Re-evaluate the cutoff after reading the body. A clock rollback
	// cannot reverse expiry already observed by this decision.
	now := max(*observed, b.now())
	*observed = now
	switch {
	case d.TTL != 0 && now >= d.TTL:
		d.Schedule = ttlExpired
	case op == cancelSchedule:
		d.Schedule, d.CanceledAt, d.CanceledBy = pb.State_STATE_CANCELED, now, "publisher"
	case op == sweepSchedule && now >= d.NotBefore:
		var m pb.Message
		if proto.Unmarshal(body, &m) != nil || !validMessage(&m) || m.Topic != d.Topic ||
			m.Id != d.MessageID || m.NotBefore != d.NotBefore || m.ExpiresAt != d.TTL {
			return errInvariant
		}
		d.Schedule, d.ReleasedAt = pb.State_STATE_AWAITING_RELAY, now
		if err = enqueue(tx, d.Topic, pk(id), &pb.Delivery{Message: &m, PublicationId: id}, nil); err != nil {
			return err
		}
	default:
		return nil
	}
	if d.Schedule != pb.State_STATE_AWAITING_RELAY {
		d.HistoryEnd, err = deadline(now, retention)
		if err != nil {
			return err
		}
		tx.put(dueKey("schedule-gc", d.HistoryEnd, id), id)
	}
	tx.remove(key)
	tx.remove(stagedKey(id))
	tx.put(pk(id), d)
	return nil
}
