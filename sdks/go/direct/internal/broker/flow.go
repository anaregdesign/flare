package broker

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Keep the frequently updated counter separate from the bounded audit trail.
// Revision counts operator commands only, independently of the KV revision
// that also fences reservations and settlement across replicas.
type flowState struct {
	Paused             bool
	Revision           uint64
	InFlight           uint32
	Clock, NextAllowed int64
}

func flowKey(group string) string { return "flow/" + component(group) }

func flowFor(tx *transaction, r route) (*flowState, error) {
	s, err := read[flowState](tx, flowKey(r.group))
	if err != nil {
		return nil, err
	}
	if s == nil {
		return &flowState{}, nil
	}
	if s.Clock < 0 || s.Clock == 0 && (s.InFlight != 0 || s.Revision == 0) ||
		s.Revision == 0 && s.Paused || s.InFlight > 2*r.partitions ||
		r.maxInFlight != 0 && s.InFlight > r.maxInFlight {
		return nil, errInvariant
	}
	var next int64
	if s.Clock != 0 && r.minInterval > 0 {
		next, err = deadline(s.Clock, r.minInterval.Milliseconds())
		if err != nil {
			return nil, err
		}
	}
	if s.NextAllowed != next {
		return nil, errInvariant
	}
	return s, nil
}

// The caller must expire a head at or beyond ttl even while paused. A zero
// result means wait without starting an attempt. An absence read still
// guards against an operator pausing before the first reservation commits.
func reserveFlow(tx *transaction, r route, now, ttl int64) (int64, time.Duration, error) {
	s, err := flowFor(tx, r)
	if err != nil {
		return 0, 0, err
	}
	now = max(now, s.Clock)
	if now <= 0 || ttl < 0 {
		return 0, 0, errInvariant
	}
	if ttl != 0 && now >= ttl {
		return now, 0, nil
	}
	if s.Paused || r.maxInFlight != 0 && s.InFlight >= r.maxInFlight {
		return 0, 0, nil
	}
	if now < s.NextAllowed {
		until := s.NextAllowed
		if ttl != 0 {
			until = min(until, ttl)
		}
		return 0, time.Duration(min(until-now, 2000)) * time.Millisecond, nil
	}
	if s.InFlight >= 2*r.partitions {
		// All lane heads are already reserved. Revalidate the lifecycle
		// observed before this read against the winning transaction.
		return 0, 0, storage.ErrConflict
	}
	if r.minInterval != 0 {
		s.NextAllowed, err = deadline(now, r.minInterval.Milliseconds())
		if err != nil {
			return 0, 0, err
		}
	}
	s.Clock = now
	s.InFlight++
	tx.put(flowKey(r.group), s)
	return now, 0, nil
}

// Only called after checking the exact active attempt. Another transaction
// may have closed it between reading the lifecycle and reading the count.
func releaseFlow(tx *transaction, r route) error {
	s, err := flowFor(tx, r)
	if err != nil {
		return err
	}
	if s.InFlight == 0 {
		return storage.ErrConflict
	}
	s.InFlight--
	tx.put(flowKey(r.group), s)
	return nil
}

func (b *Broker) GetSubscription(ctx context.Context, caller string, req *pb.GetSubscriptionRequest) (*pb.GetSubscriptionResponse, error) {
	r, ok := b.routes[req.GetSubscription()]
	if !ok || !b.auth(caller).canRead(r) {
		return nil, ErrDenied
	}
	s, err := flowFor(b.transaction(ctx), r)
	if err != nil {
		return nil, err
	}
	return &pb.GetSubscriptionResponse{
		Subscription: r.group, Paused: s.Paused, Revision: s.Revision,
		MaxInFlight: r.maxInFlight, MinIntervalMillis: r.minInterval.Milliseconds(),
		InFlight: s.InFlight, NextAllowedAt: s.NextAllowed,
	}, nil
}

const pauseRetention = 64

type pauseAudit []*pb.SetPausedResponse

func pauseKey(group string) string { return "pause/" + component(group) }

func (audit pauseAudit) lookup(actor string, req *pb.SetPausedRequest) (*pb.SetPausedResponse, error) {
	for _, rec := range audit {
		if rec == nil || rec.Subscription != req.Subscription || rec.Revision == 0 {
			return nil, errInvariant
		}
		if rec.OperationId == req.OperationId {
			if rec.Actor != actor || rec.Paused != req.Paused || rec.Revision-1 != req.ExpectedRevision {
				return nil, ErrUsed
			}
			return rec, nil
		}
	}
	return nil, nil
}

func (b *Broker) SetPaused(ctx context.Context, caller string, req *pb.SetPausedRequest) (*pb.SetPausedResponse, error) {
	a := b.auth(caller).groups[req.GetSubscription()]
	r, ok := b.routes[req.GetSubscription()]
	if !ok || a.operator == "" || a.group != r.group {
		return nil, ErrDenied
	}
	if len(req.OperationId) == 0 || len(req.OperationId) > 256 || strings.IndexFunc(req.OperationId, func(c rune) bool { return c < 33 || c > 126 }) >= 0 {
		return nil, ErrInvalid
	}
	key := pauseKey(r.group)
	var result *pb.SetPausedResponse
	err := b.update(ctx, func(tx *transaction) error {
		result = nil
		s, err := flowFor(tx, r)
		if err != nil {
			return err
		}
		var history pauseAudit
		saved, err := read[pauseAudit](tx, key)
		if err != nil {
			return err
		}
		if saved != nil {
			history = *saved
		}
		if uint64(len(history)) != min(s.Revision, pauseRetention) ||
			len(history) > 0 && (history[0].GetRevision() != s.Revision || history[0].GetPaused() != s.Paused) {
			// A concurrent pause can change both rows between the two reads.
			if _, err := tx.get(flowKey(r.group)); err != nil {
				return err
			}
			return errInvariant
		}
		result, err = history.lookup(a.operator, req)
		if err != nil || result != nil {
			return err
		}
		if s.Revision != req.ExpectedRevision {
			return ErrStale
		}
		now := max(b.now(), s.Clock)
		if len(history) != 0 {
			now = max(now, history[0].RecordedAt)
		}
		if s.Revision == math.MaxUint64 || now <= 0 {
			return errInvariant
		}
		s.Revision++
		s.Paused = req.Paused
		result = &pb.SetPausedResponse{
			Subscription: r.group, Paused: s.Paused, Revision: s.Revision,
			OperationId: req.OperationId, Actor: a.operator, RecordedAt: now,
		}
		tx.put(flowKey(r.group), s)
		tx.put(key, append(pauseAudit{result}, history[:min(len(history), pauseRetention-1)]...))
		return nil
	})
	if errors.Is(err, storage.ErrUnknown) {
		// A lost reply authorizes a read of the exact receipt only.
		if history, readErr := read[pauseAudit](b.transaction(ctx), key); readErr == nil && history != nil {
			if rec, lookupErr := history.lookup(a.operator, req); lookupErr == nil && rec != nil {
				return rec, nil
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}
