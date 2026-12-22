package broker

import (
	"context"
	"encoding/base64"
	"math"
	"strconv"
	"strings"

	"github.com/anaregdesign/hitch/sdk"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
)

func deadID(id, group string, cycle uint64) string {
	return component(id + "\x00" + group + "\x00" + strconv.FormatUint(cycle, 10))
}
func deadKey(d *pb.DeadLetter) string {
	return dueKey("dead/"+component(d.Subscription), d.FailedAt, d.DeadLetterId)
}

type entry struct {
	id, group string
	cycle     uint64
}

func (e entry) key() string { return historyPrefix(e.id, e.group) + "dead/" + serial(e.cycle) }
func (b *Broker) operator(caller, key string) (entry, access, error) {
	var a access
	g := b.auth(caller)
	if !g.hasOperator {
		return entry{}, a, ErrDenied
	}
	if !validID(key) {
		return entry{}, a, ErrInvalid
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(key)
	parts := strings.Split(string(raw), "\x00")
	if err != nil || len(parts) != 3 || !validID(parts[0]) || !sdk.ValidKeyspace(parts[1]) {
		return entry{}, a, ErrInvalid
	}
	cycle, err := strconv.ParseUint(parts[2], 10, 64)
	if err != nil || deadID(parts[0], parts[1], cycle) != key {
		return entry{}, a, ErrInvalid
	}
	a = g.groups[parts[1]]
	if a.operator == "" {
		return entry{}, a, ErrDenied
	}
	return entry{parts[0], parts[1], cycle}, a, nil
}

func (b *Broker) GetDeadLetter(ctx context.Context, caller string, req *pb.GetDeadLetterRequest) (*pb.GetDeadLetterResponse, error) {
	e, a, err := b.operator(caller, req.DeadLetterId)
	if err != nil {
		return nil, err
	}
	if req.IncludePayload && !a.payload {
		return nil, ErrDenied
	}
	if _, err = b.visible(ctx, e.id, e.group); err != nil {
		return nil, err
	}
	tx := b.transaction(ctx)
	dl, err := read[pb.DeadLetter](tx, e.key())
	if err != nil {
		return nil, err
	}
	if dl == nil {
		return nil, ErrMissing
	}
	out := &pb.GetDeadLetterResponse{DeadLetter: dl}
	if req.IncludePayload {
		if dl.State != held {
			return nil, ErrStale
		}
		var bodyErr error
		out.Message, bodyErr = payload(tx, e.id, e.group)
		// Recheck the entry to avoid returning a different cycle's payload.
		if _, err = tx.get(e.key()); err != nil {
			return nil, err
		}
		if bodyErr != nil {
			return nil, bodyErr
		}
	}
	return out, nil
}

type operation struct {
	dead, op string
	revision uint64
	reason   pb.Reason
	action   pb.State
}

func (b *Broker) operate(ctx context.Context, caller string, req operation) (*pb.HistoryRecord, error) {
	e, a, err := b.operator(caller, req.dead)
	if err != nil {
		return nil, err
	}
	if req.action == discarded && !a.discard {
		return nil, ErrDenied
	}
	if req.revision == 0 || len(req.op) == 0 || len(req.op) > 256 || strings.IndexFunc(req.op, func(c rune) bool { return c < 33 || c > 126 }) >= 0 {
		return nil, ErrInvalid
	}
	r := b.routes[e.group]
	var result *pb.HistoryRecord
	var replay bool
	err = b.update(ctx, func(tx *transaction) error {
		result = nil
		x, err := read[lifecycle](tx, rowKey(e.id, e.group))
		if err != nil {
			return err
		}
		if x == nil {
			return ErrMissing
		}
		now := max(x.Clock, b.now())
		if x.Expires != 0 && x.Expires <= now {
			return historyExpired(now)
		}
		opKey := historyPrefix(e.id, e.group) + "op/" + serial(e.cycle)
		saved, err := read[pb.HistoryRecord](tx, opKey)
		if err != nil {
			return err
		}
		if saved != nil {
			if saved.OperationId != req.op {
				return ErrStale
			}
			if saved.Actor != a.operator || saved.ReasonCode != req.reason || saved.Outcome != req.action || saved.Revision-1 != req.revision {
				return ErrUsed
			}
			result, replay = saved, true
			return nil
		}
		dl, err := read[pb.DeadLetter](tx, e.key())
		if err != nil {
			return err
		}
		if dl == nil {
			return ErrMissing
		}
		if x.State != held || x.Revision != req.revision || x.Dead != req.dead || x.Cycle != e.cycle || dl.State != held {
			return ErrStale
		}
		if req.action == queued && x.elapsed(now) {
			// Persist the first observation even when the clock subsequently rolls back.
			if x.Clock < x.TTL {
				x.Clock = now
				tx.put(rowKey(e.id, e.group), x)
			}
			return nil
		}
		tx.remove(deadKey(dl))
		x.Clock = now
		result, replay = x.record(r), false
		result.OperationId, result.Actor, result.ReasonCode, result.Outcome = req.op, a.operator, req.reason, req.action
		x.append(tx, result)
		tx.put(opKey, result)
		dl.State, dl.Revision = req.action, x.Revision
		tx.put(e.key(), dl)
		x.State = req.action
		if x.State == queued {
			if x.Cycle == math.MaxUint64 {
				return errInvariant
			}
			msg, err := payload(tx, e.id, e.group)
			if err != nil {
				return err
			}
			x.Cycle++
			x.Continued, x.Failures = 0, 0 // Preserve the checkpoint across Redrive.
			x.Attempt, x.Delivery, x.Dead, x.Reserved, x.Deadline = 0, "", "", 0, 0
			envelope := &pb.Delivery{Message: msg, Subscription: x.Group, Cycle: x.Cycle, PublicationId: x.ID, Origin: x.Origin}
			if err = enqueue(tx, r.retry, rowKey(x.ID, x.Group), envelope, nil); err != nil {
				return err
			}
		} else if err = x.finish(tx); err != nil {
			return err
		}
		tx.put(rowKey(x.ID, x.Group), x)
		return nil
	})
	if observed, expired := err.(historyExpired); expired {
		return nil, b.expire(ctx, e.id, e.group, int64(observed))
	}
	if err == nil && result == nil {
		return nil, ErrStale
	}
	if b.metrics != nil && err == nil && !replay {
		b.metrics.actions.WithLabelValues(r.group, req.action.String()).Inc()
	}
	return result, err
}

func (b *Broker) Redrive(ctx context.Context, caller string, req *pb.RedriveRequest) (*pb.RedriveResponse, error) {
	if req.ReasonCode != pb.Reason_REASON_REMEDIATED && req.ReasonCode != pb.Reason_REASON_RETRY_APPROVED {
		return nil, ErrInvalid
	}
	action, err := b.operate(ctx, caller, operation{req.DeadLetterId, req.OperationId, req.ExpectedRevision, req.ReasonCode, queued})
	if err != nil {
		return nil, err
	}
	return &pb.RedriveResponse{Action: action, Cycle: action.Cycle + 1}, nil
}
func (b *Broker) Discard(ctx context.Context, caller string, req *pb.DiscardRequest) (*pb.DiscardResponse, error) {
	if req.ReasonCode < pb.Reason_REASON_DUPLICATE || req.ReasonCode > pb.Reason_REASON_UNPROCESSABLE {
		return nil, ErrInvalid
	}
	action, err := b.operate(ctx, caller, operation{req.DeadLetterId, req.OperationId, req.ExpectedRevision, req.ReasonCode, discarded})
	if err != nil {
		return nil, err
	}
	return &pb.DiscardResponse{Action: action, Cycle: action.Cycle}, nil
}
