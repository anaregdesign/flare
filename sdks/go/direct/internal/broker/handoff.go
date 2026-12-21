package broker

import (
	"context"
	"sync"
	"sync/atomic"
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

func (a *assignment) release(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p, err := a.b.store.Inspect(ctx, a.scope)
	if err != nil {
		return err
	}
	if p.Owner != a.owner || p.Epoch == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The owner can change between inspection and release. Never refresh
	// the epoch after an uncertain reply. Expiry remains a safe fallback.
	err = a.b.store.Release(ctx, a.scope, a.owner, p.Epoch)
	if err != nil && ctx.Err() == nil {
		// A lost reply or stale rejection may follow a successful handoff.
		if after, check := a.b.store.Inspect(ctx, a.scope); check == nil && (after.Owner != p.Owner || after.Epoch != p.Epoch) {
			return nil
		}
	}
	return err
}
