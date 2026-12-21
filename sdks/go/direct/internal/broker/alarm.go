package broker

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

var maintenanceIndexes = [...]string{"lease", "ttl", "retry", "schedule", "schedule-gc", "dedup-gc", "history-gc", "purge"}

// Index suffixes are a positive Unix millisecond timestamp followed by the job ID.
func indexMillis(suffix string) (int64, bool) {
	raw, _, found := strings.Cut(suffix, "/")
	ms, err := strconv.ParseInt(raw, 10, 64)
	return ms, found && err == nil && ms > 0
}

// Zero denotes the absence of a deadline.
func earlier(a, b int64) int64 {
	if a == 0 || b != 0 && b < a {
		return b
	}
	return a
}

// One pending deadline and one wake per broker, including RPC-only replicas.
// Further writes only wake the worker if they move the deadline earlier.
type maintenanceAlarm struct {
	mu      sync.Mutex
	next    int64
	changed chan struct{}
}

func (a *maintenanceAlarm) hint(at int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if earlier(a.next, at) != a.next {
		a.next = at
		select {
		case a.changed <- struct{}{}:
		default:
		}
	}
}

// A confirmed local write may shorten the wait. Unknown outcomes, remote
// writes and missed notifications are recovered from the ordered indexes.
func (b *Broker) apply(ctx context.Context, change storage.Change) error {
	if err := b.store.Apply(ctx, change); err != nil {
		return err
	}
	var next int64
	for key, value := range change.Writes {
		if value == nil {
			continue
		}
		prefix, suffix, _ := strings.Cut(key, "/")
		if prefix == "purge" {
			next = b.now()
			break
		}
		if slices.Contains(maintenanceIndexes[:], prefix) {
			if at, ok := indexMillis(suffix); ok {
				next = earlier(next, at)
			}
		}
	}
	if next != 0 {
		b.alarm.hint(next)
	}
	return nil
}

func recoveryDelay(busy bool) time.Duration {
	if busy {
		return time.Second
	}
	return 5 * time.Second
}

func maintenanceDelay(now, next int64, remaining time.Duration) time.Duration {
	if next == 0 {
		return remaining
	}
	// Clamp before converting to nanoseconds. NotBefore may reach MaxInt64.
	ms := min(max(0, next-max(now, 0)), recoveryDelay(false).Milliseconds())
	return min(time.Duration(ms)*time.Millisecond, remaining)
}

func (b *Broker) runMaintenance(ctx context.Context) {
	for ctx.Err() == nil {
		// All earlier hints refer to confirmed writes visible to this scan.
		// Keep any hints racing the scan, including writes to visited indexes.
		b.alarm.mu.Lock()
		b.alarm.next = 0
		b.alarm.mu.Unlock()
		next, busy := b.sweep(ctx)
		b.waitMaintenance(ctx, next, busy)
	}
}

func (b *Broker) waitMaintenance(ctx context.Context, next int64, busy bool) {
	// Keep the original monotonic cutoff even if wall time rolls back
	// before a later notification. Always re-read durable state on wake.
	start := time.Now()
	end := start.Add(maintenanceDelay(b.now(), next, recoveryDelay(busy)))
	timer := time.NewTimer(time.Until(end))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			return
		case <-b.alarm.changed:
			b.alarm.mu.Lock()
			hint := b.alarm.next
			b.alarm.mu.Unlock()
			now := time.Now()
			delay := maintenanceDelay(b.now(), hint, end.Sub(now))
			if delay <= 0 {
				return
			}
			if candidate := now.Add(delay); candidate.Before(end) {
				end = candidate
				timer.Reset(time.Until(end))
			}
		}
	}
}
