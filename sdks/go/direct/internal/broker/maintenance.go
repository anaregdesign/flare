package broker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Preserve the time observed by a saved-decision lookup until guarded GC.
type historyExpired int64

func (historyExpired) Error() string { return "history reached expiration" }

type expirySlot struct{ SlotKey, BucketKey, ID string }

// Each maintenance pass uses bounded work. Logical deadlines are enforced on
// reads too. No correctness condition depends on when the sweeper runs.
func (b *Broker) sweep(ctx context.Context) (next int64, busy bool) {
	for _, prefix := range maintenanceIndexes {
		if ctx.Err() != nil {
			return
		}
		rows, err := b.store.Scan(ctx, prefix+"/", "", 32)
		if err != nil {
			busy = true
			if b.metrics != nil && ctx.Err() == nil {
				b.metrics.maintenanceFailures.WithLabelValues(prefix).Inc()
			}
			slog.Warn("maintenance scan unavailable", "index", prefix)
			continue
		}
		if b.metrics != nil && prefix != "purge" {
			if ts, ok := firstTimestamp(prefix, rows); ok {
				b.metrics.oldestDue.WithLabelValues(prefix).Set(ts)
			}
		}
		for _, row := range rows {
			if ctx.Err() != nil {
				return
			}
			observed := b.now()
			if prefix != "purge" {
				at, ok := indexMillis(strings.TrimPrefix(row.Key, prefix+"/"))
				if !ok {
					busy = true
					break
				}
				if at > observed {
					// The index is ordered. Later rows cannot be due sooner.
					next = earlier(next, at)
					break
				}
			}
			// The page may have a continuation, even if fewer than 32
			// records were visible. Recheck after a bounded pause.
			busy = true
			if err = b.maintain(ctx, prefix, row, observed); err != nil && !errors.Is(err, ErrStale) && !errors.Is(err, ErrMissing) && !errors.Is(err, storage.ErrConflict) {
				if b.metrics != nil && ctx.Err() == nil {
					b.metrics.maintenanceFailures.WithLabelValues(prefix).Inc()
				}
				slog.Warn("maintenance delayed", "index", prefix)
			}
		}
	}
	return next, busy
}

func (b *Broker) maintain(ctx context.Context, prefix string, row storage.Record, observed int64) error {
	if prefix == "dedup-gc" {
		var job expirySlot
		if json.Unmarshal(row.Value, &job) != nil {
			return errInvariant
		}
		return b.update(ctx, func(tx *transaction) error {
			jobNow, err := read[expirySlot](tx, row.Key)
			if err != nil || jobNow == nil {
				return err
			}
			if job != *jobNow {
				return errInvariant
			}
			slot, err := read[slot](tx, job.SlotKey)
			if err != nil {
				return err
			}
			if slot != nil && slot.ID == job.ID {
				clock, err := read[bucket](tx, job.BucketKey)
				if err != nil {
					return err
				}
				if clock == nil {
					return errInvariant
				}
				clock.Clock = max(clock.Clock, b.now())
				if clock.Clock < slot.Expires {
					return nil
				}
				tx.put(job.BucketKey, clock)
				tx.remove(job.SlotKey)
			}
			tx.remove(row.Key)
			return nil
		})
	}
	if prefix == "schedule" || prefix == "schedule-gc" {
		var id string
		if json.Unmarshal(row.Value, &id) != nil || !validID(id) {
			return errInvariant
		}
		_, err := b.publication(ctx, id, grants{}, sweepSchedule, observed)
		return err
	}
	var job workRef
	if json.Unmarshal(row.Value, &job) != nil {
		return errInvariant
	}
	if prefix == "ttl" {
		return b.expireHead(ctx, job, observed)
	}
	if prefix == "history-gc" {
		return b.expire(ctx, job.ID, job.Group, observed)
	}
	if prefix == "purge" {
		// A tombstone is enqueued only after the entire archive became immutable
		// and invisible. Reclaim pages below the 128-operation transaction cap.
		rows, err := b.store.Scan(ctx, historyPrefix(job.ID, job.Group), "", 48)
		if err != nil {
			return err
		}
		change := storage.Change{Expected: map[string][]byte{row.Key: row.Revision}, Writes: map[string][]byte{}}
		if len(rows) == 0 {
			change.Writes[row.Key] = nil
		}
		for _, old := range rows {
			change.Expected[old.Key] = old.Revision
			change.Writes[old.Key] = nil
		}
		return b.store.Apply(ctx, change)
	}
	x, err := read[lifecycle](b.transaction(ctx), rowKey(job.ID, job.Group))
	if err != nil || x == nil {
		return err
	}
	r := b.routes[job.Group]
	if prefix == "retry" {
		if x.State == waiting && x.Due <= b.now() {
			// The lifecycle retains its due time even without a waiting
			// Pull client. Retire the notification to unblock later pages.
			b.signal(r.lane(x.Lane, x.Partition))
			return b.store.Apply(ctx, storage.Change{
				Expected: map[string][]byte{row.Key: row.Revision},
				Writes:   map[string][]byte{row.Key: nil},
			})
		}
		return nil
	}
	observed = max(observed, b.now(), x.Clock)
	if x.State != active || x.Deadline > observed || row.Key != dueKey("lease", x.Deadline, ref(job.ID, job.Group)) {
		return nil
	}
	_, err = b.settle(ctx, r, outcome{expiry: x.Deadline, observed: observed, reason: pb.Reason_REASON_LEASE_EXPIRED, receipt: &pb.Receipt{Subscription: x.Group, PublicationId: x.ID, Lane: x.Lane, Partition: x.Partition, Cycle: x.Cycle, DeliveryId: x.Delivery}})
	return err
}

// Remove visibility, shared indexes and the history timer in a single Apply.
// Cleanup never removes the lane's settled prefix or changes another lifecycle.
func (b *Broker) expire(ctx context.Context, id, group string, observed int64) error {
	err := b.update(ctx, func(tx *transaction) error {
		x, err := read[lifecycle](tx, rowKey(id, group))
		if err != nil || x == nil {
			return err
		}
		// Keep the first expiry observation even if Apply conflicts and
		// the service clock rolls back before the next guarded attempt.
		observed = max(observed, x.Clock, b.now())
		if x.Expires == 0 || x.Expires > observed || (x.State != acknowledged && x.State != discarded && x.State != ttlExpired) {
			return ErrStale
		}
		d, err := read[descriptor](tx, pk(id))
		if err != nil {
			return err
		}
		if d == nil || d.Origin == nil || d.Expired == nil || d.Expired[group] {
			// A competing collector can remove x between our two reads.
			if _, err := tx.get(rowKey(id, group)); err != nil {
				return err
			}
			return errInvariant
		}
		d.Expired[group] = true
		if len(d.Expired) == len(d.Groups) {
			tx.remove(pk(id))
			tx.remove(eventKey(d.Origin.EventId))
		} else {
			tx.put(pk(id), d)
		}
		tx.remove(rowKey(id, group))
		tx.remove(dueKey("history-gc", x.Expires, ref(id, group)))
		tx.put("purge/"+ref(id, group), workRef{id, group})
		return nil
	})
	if err != nil {
		return err
	}
	return ErrMissing
}

func (b *Broker) visible(ctx context.Context, id, group string) (*lifecycle, error) {
	x, err := read[lifecycle](b.transaction(ctx), rowKey(id, group))
	if err != nil {
		return nil, err
	}
	if x == nil {
		return nil, ErrMissing
	}
	if now := max(x.Clock, b.now()); x.Expires != 0 && x.Expires <= now {
		return nil, b.expire(ctx, id, group, now)
	}
	return x, nil
}

func validID(id string) bool {
	return len(id) > 0 && len(id) <= 256 && strings.IndexFunc(id, func(c rune) bool {
		return !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c == '-')
	}) < 0
}
