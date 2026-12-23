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

// One pending hint per prefix, including on RPC-only replicas.
type maintenanceAlarm struct {
	mu   sync.Mutex
	next [len(maintenanceIndexes)]int64
	wake func()
}

func (a *maintenanceAlarm) hint(prefix string, at int64) {
	index := slices.Index(maintenanceIndexes[:], prefix)
	if index < 0 || at <= 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if earlier(a.next[index], at) != a.next[index] {
		a.next[index] = at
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
	for key, value := range change.Writes {
		if value == nil {
			continue
		}
		prefix, suffix, _ := strings.Cut(key, "/")
		if prefix == "purge" {
			b.alarm.hint(prefix, b.now())
		} else if slices.Contains(maintenanceIndexes[:], prefix) {
			if at, ok := indexMillis(suffix); ok {
				b.alarm.hint(prefix, at)
			}
		}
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
	var ends [len(maintenanceIndexes)]time.Time
	rotation := 0
	b.alarm.mu.Lock()
	b.alarm.wake = func() { b.wake(b.id("maintenance")) }
	b.alarm.mu.Unlock()
	return func(ctx context.Context) workerpool.Result {
		now := time.Now()
		var due [len(maintenanceIndexes)]bool
		b.alarm.mu.Lock()
		for i := range maintenanceIndexes {
			d := maintenanceDelay(b.now(), b.alarm.next[i], ends[i].Sub(now))
			ends[i] = now.Add(d)
			if d <= 0 {
				due[i] = true
				// Only hints present before this pass are consumed.
				b.alarm.next[i] = 0
			}
		}
		b.alarm.mu.Unlock()
		pass, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		for offset := range maintenanceIndexes {
			i := (rotation + offset) % len(maintenanceIndexes)
			if !due[i] {
				continue
			}
			if pass.Err() != nil {
				ends[i] = time.Now().Add(time.Second)
				continue
			}
			next, busy := b.sweepPrefix(pass, maintenanceIndexes[i])
			ends[i] = time.Now().Add(maintenanceDelay(b.now(), next, recoveryDelay(busy)))
		}
		rotation = (rotation + 1) % len(maintenanceIndexes)
		now = time.Now()
		var end time.Time
		b.alarm.mu.Lock()
		for i := range maintenanceIndexes {
			ends[i] = now.Add(maintenanceDelay(b.now(), b.alarm.next[i], ends[i].Sub(now)))
			if end.IsZero() || ends[i].Before(end) {
				end = ends[i]
			}
		}
		b.alarm.mu.Unlock()
		return workerpool.Result{Next: end}
	}
}
