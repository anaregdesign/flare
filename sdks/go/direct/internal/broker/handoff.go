package broker

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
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
	var wg sync.WaitGroup
	var index atomic.Int64
	var first sync.Once
	var failure error
	for range min(8, len(all)) {
		wg.Go(func() {
			for ctx.Err() == nil {
				i := index.Add(1) - 1
				if i >= int64(len(all)) {
					return
				}
				if err := all[i].release(ctx); err != nil {
					first.Do(func() { failure = err })
				}
			}
		})
	}
	wg.Wait()
	if failure != nil {
		return failure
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

func (a *assignment) inspectForRelease(ctx context.Context) (storage.Progress, error) {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return storage.Progress{}, err
		}
		p, err := a.b.store.Inspect(ctx, a.scope)
		if !retryHandoff(attempt, ctx, err, true) {
			return p, err
		}
		if err := handoffDelay(ctx, attempt); err != nil {
			return storage.Progress{}, err
		}
	}
}

func (a *assignment) release(ctx context.Context) error {
	p, err := a.inspectForRelease(ctx)
	if err != nil {
		return err
	}
	if p.Owner != a.owner || p.Epoch == 0 {
		return nil
	}
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Never replace the first observed epoch. Store serialization
		// fences a race after confirmation or a late duplicate request.
		err = a.b.store.Release(ctx, a.scope, a.owner, p.Epoch)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		after, check := a.inspectForRelease(ctx)
		if check != nil {
			return check
		}
		if !bytes.Equal(after.Incarnation, p.Incarnation) {
			return err
		}
		same := after.Owner == p.Owner && after.Epoch == p.Epoch
		// A pinned static Group can keep the old Owner in Inspect after
		// expiry. A fenced release followed by a valid inspection leaves
		// no releasable lease for this worker. It does not prove a commit.
		if !same || errors.Is(err, storage.ErrAssignmentChanged) {
			return nil
		}
		if !retryHandoff(attempt, ctx, err, same) {
			return err
		}
		if err := handoffDelay(ctx, attempt); err != nil {
			return err
		}
	}
}
