package broker

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// ReleaseAssignments runs once after the worker run has joined, before
// closing the shared Hitch client. A single bounded sweep covers all
// Namespaces, including idle streams whose readiness frame may have been lost.
func ReleaseAssignments(ctx context.Context, brokers map[string]*Broker) error {
	var all []*assignment
	for _, b := range brokers {
		for _, a := range b.assignments {
			if a.attempted {
				all = append(all, a)
			}
		}
	}
	return releaseAll(ctx, all)
}

func samePin(m storage.Member, p storage.Progress) bool {
	return m.Epoch != 0 && m.Epoch == p.Epoch && m.Owner == p.Owner && m.Generation == p.Generation && m.RoutingRevision == p.RoutingRevision && bytes.Equal(m.Incarnation, p.Incarnation)
}

func inspectForRelease(ctx context.Context, all []*assignment, members []storage.Member) ([]storage.Progress, error) {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p, err := inspect(ctx, all, members)
		if !retryHandoff(attempt, ctx, err, true) {
			if err == nil && len(p) != len(all) {
				return nil, storage.ErrUnavailable
			}
			return p, err
		}
		if err := handoffDelay(ctx, attempt); err != nil {
			return nil, err
		}
	}
}

func releaseBatch(ctx context.Context, all []*assignment, m []storage.Member) []error {
	if control := all[0].b.control; control != nil {
		return releasePinned(ctx, m, control.Release)
	}
	out := make([]error, len(all))
	for i, a := range all {
		if err := ctx.Err(); err != nil {
			out[i] = err
			continue
		}
		out[i] = a.b.store.Release(ctx, a.scope, a.owner, m[i].Epoch)
	}
	return out
}

// Hitch groups all supplied pins by destination before starting up to
// four chunk calls. A large contiguous group can occupy every slot.
// Limit each call to four full chunks worth of interleaved pins so
// independent routes can make progress before the handoff deadline.
func releasePinned(ctx context.Context, m []storage.Member, send func(context.Context, []storage.Member) []error) []error {
	const batch = 4 * 256
	if len(m) <= batch {
		return send(ctx, m)
	}
	order := wireOrder(len(m))
	results := make([]error, len(m))
	for len(order) > 0 {
		if ctx.Err() != nil {
			return nil
		}
		ids := order[:min(batch, len(order))]
		pins := make([]storage.Member, len(ids))
		for i, j := range ids {
			pins[i] = m[j]
		}
		replies := send(ctx, pins)
		if len(replies) != len(ids) {
			return nil
		}
		for i, j := range ids {
			results[j] = replies[i]
		}
		order = order[len(ids):]
	}
	return results
}

func releaseAll(ctx context.Context, all []*assignment) error {
	if len(all) == 0 {
		return ctx.Err()
	}
	members := positions(all)
	info, err := inspectForRelease(ctx, all, members)
	if err != nil {
		return err
	}
	var selected []*assignment
	var pins []storage.Member
	for i, p := range info {
		m := members[i]
		if p.Owner != m.Owner || p.Epoch == 0 {
			continue
		}
		if all[i].b.control != nil && (!p.LeaseActive || p.Generation != all[i].generation || p.Managed && p.Assigned != m.Owner) {
			continue
		}
		m.Incarnation = p.Incarnation
		m.Epoch = p.Epoch
		m.Generation = p.Generation
		m.RoutingRevision = p.RoutingRevision
		selected = append(selected, all[i])
		pins = append(pins, m)
	}
	var first error
	for attempt := 1; len(selected) > 0; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		replies := releaseBatch(ctx, selected, pins)
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(replies) != len(pins) {
			return storage.ErrUnavailable
		}
		var failures []error
		var check []*assignment
		var original []storage.Member
		for i, reply := range replies {
			if reply == nil {
				continue
			}
			failures = append(failures, reply)
			check = append(check, selected[i])
			original = append(original, pins[i])
		}
		if len(check) == 0 {
			break
		}
		after, err := inspectForRelease(ctx, check, original)
		if err != nil {
			return err
		}
		selected, pins = nil, nil
		for i, p := range after {
			m, e := original[i], failures[i]
			if !bytes.Equal(p.Incarnation, m.Incarnation) || p.RoutingRevision != m.RoutingRevision {
				return e
			}
			// A changed or fenced lease cannot authorize replay. This does
			// not prove the previous release committed.
			if !samePin(m, p) || check[i].b.control != nil && !p.LeaseActive || check[i].b.control == nil && errors.Is(e, storage.ErrAssignmentChanged) {
				continue
			}
			if !retryHandoff(attempt, ctx, e, true) {
				if first == nil {
					first = e
				}
				continue
			}
			selected = append(selected, check[i])
			pins = append(pins, m)
		}
		if len(selected) > 0 {
			if err := handoffDelay(ctx, attempt); err != nil {
				return err
			}
		}
	}
	if first != nil {
		return first
	}
	return ctx.Err()
}

// Attempts are one-based. Only an explicit Unavailable status can
// consume another attempt. The host's deadline bounds the whole sweep.
func retryHandoff(attempt int, ctx context.Context, err error, same bool) bool {
	return attempt < 3 && ctx.Err() == nil && errors.Is(err, storage.ErrUnavailable) && same
}

func handoffDelay(ctx context.Context, attempt int) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(attempt) * 50 * time.Millisecond):
		return ctx.Err()
	}
}
