package broker

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Only the winning invocation holds this lease. The duration starts at
// selection of the reservation, including time spent confirming the write.
// A later service clock reading can shorten the remaining time. A rollback
// must never extend it or backdate the decision.
type pushLease struct {
	broker              *Broker
	dispatched, decided atomic.Bool
	checkpoint          uint64
	deadline            int64
	floor               int64
	until               time.Time
	conflicts           int
}

// Sample monotonic time before service time. A pause after reading the
// service clock must not move the cutoff forward.
func (l *pushLease) live(at time.Time, now int64) bool {
	l.floor = max(l.floor, now)
	if l.floor >= l.deadline {
		return false
	}
	if end := at.Add(time.Duration(l.deadline-l.floor) * time.Millisecond); end.Before(l.until) {
		l.until = end
	}
	return time.Now().Before(l.until)
}

// A confirmed conflict rejected the write. Keep the original HTTP outcome
// and rebuild only its guarded settlement while the lease is live. The
// ordinary retry count must not discard the response under sustained
// contention on the shared Subscription row.
func (b *Broker) updateSettlement(ctx context.Context, l *pushLease, fn func(*transaction) error) error {
	if l == nil {
		return b.update(ctx, fn)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !l.live(time.Now(), b.now()) {
			return ErrStale
		}
		reads, cancel := context.WithDeadline(ctx, l.until)
		tx := b.transaction(reads)
		err := fn(tx)
		cancel()
		if err == nil {
			err = tx.err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !l.live(time.Now(), b.now()) {
			return ErrStale
		}
		if err == nil && len(tx.change.Writes) > 0 {
			// Do not interrupt an in-flight Apply or overwrite its outcome
			// with a local timeout, even if the lease elapsed in the Store.
			err = b.apply(ctx, tx.change)
		}
		if !errors.Is(err, storage.ErrConflict) || errors.Is(err, storage.ErrUnknown) {
			return err
		}
		l.conflicts++
		if err := ctx.Err(); err != nil {
			return err
		}
		if !l.live(time.Now(), b.now()) {
			return ErrStale
		}
		delay := min(time.Until(l.until), time.Millisecond<<min(l.conflicts-1, 7))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}
