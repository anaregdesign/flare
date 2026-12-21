package broker

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anaregdesign/camp/workerpool"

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
	mu   sync.Mutex
	next int64
	wake func()
}

func (a *maintenanceAlarm) hint(at int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if earlier(a.next, at) != a.next {
		a.next = at
		if a.wake != nil {
			a.wake()
		}
	}
}

// A confirmed local write may shorten the wait. Unknown outcomes, remote
// writes and missed notifications are recovered from the ordered indexes.
func (b *Broker) apply(ctx context.Context, change storage.Change) error {
	if err := b.store.Apply(ctx, change); err != nil {
		return err
	}
	if change.Publish != nil && b.pool.Load() != nil {
		for _, scope := range b.scopes {
			if scope.Topic == change.Publish.Topic {
				b.wake(b.scopeID("receive", scope))
			}
		}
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

// Hints can shorten, never postpone, a monotonic recovery cutoff.
func (b *Broker) maintenanceStep() func(context.Context) workerpool.Result {
	var end time.Time
	b.alarm.mu.Lock()
	b.alarm.wake = func() { b.wake(b.id("maintenance")) }
	b.alarm.mu.Unlock()
	return func(ctx context.Context) workerpool.Result {
		now := time.Now()
		b.alarm.mu.Lock()
		if d := maintenanceDelay(b.now(), b.alarm.next, end.Sub(now)); d > 0 {
			b.alarm.mu.Unlock()
			end = now.Add(d)
			return workerpool.Result{Next: end}
		}
		// Preserve hints racing the scan, including writes to visited indexes.
		b.alarm.next = 0
		b.alarm.mu.Unlock()
		pass, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		next, busy := b.sweep(pass)
		end = time.Now().Add(maintenanceDelay(b.now(), next, recoveryDelay(busy)))
		return workerpool.Result{Next: end}
	}
}
