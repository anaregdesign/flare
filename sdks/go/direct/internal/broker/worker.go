package broker

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"sync"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/encoding/protojson"
)

func (b *Broker) signal(s storage.Scope) {
	select {
	case b.wake[s] <- struct{}{}:
	default:
	}
}

func (b *Broker) Run(ctx context.Context) {
	var workers sync.WaitGroup
	for _, g := range b.grants {
		for _, grant := range g.publishers {
			if grant.tickInterval > 0 {
				workers.Go(func() { b.runTicks(ctx, grant) })
			}
		}
	}
	if b.metrics != nil {
		workers.Go(func() { b.sampleQueues(ctx) })
	}
	workers.Go(func() {
		for ctx.Err() == nil {
			b.sweep(ctx)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	})
	for _, scope := range b.scopes {
		workers.Go(func() {
			owner := "whistle-" + rand.Text()
			delay := 250 * time.Millisecond
			for ctx.Err() == nil {
				err := b.process(ctx, scope, owner)
				if ctx.Err() != nil {
					return
				}
				if err == nil {
					delay = 250 * time.Millisecond
					continue
				}
				if b.metrics != nil {
					b.metrics.workerRetries.WithLabelValues(b.scopeLabels(scope)...).Inc()
				}
				// Never log a storage or transport error with embedded message material.
				slog.Warn("retrying transport", "topic", scope.Topic, "group", scope.Group, "partition", scope.Partition, "delay", delay, "cause", workerErrorClass(err))
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
				delay = min(4*time.Second, delay*2)
			}
		})
	}
	workers.Wait()
}

func workerErrorClass(err error) string {
	switch {
	case errors.Is(err, storage.ErrUnknown):
		return "unknown"
	case errors.Is(err, storage.ErrConflict):
		return "conflict"
	case errors.Is(err, storage.ErrFull):
		return "capacity"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, errInvariant):
		return "invariant"
	default:
		return "other"
	}
}

func (b *Broker) process(ctx context.Context, s storage.Scope, owner string) error {
	f, err := b.store.Receive(ctx, s, owner)
	if err != nil {
		return err
	}
	done, err := b.bind(ctx, s, f)
	if err != nil {
		return err
	}
	r := b.routes[s.Group]
	l := r.laneFor(s)
	for !done {
		var delay time.Duration
		if r.push != nil {
			// Drop earlier hints (including our own retry settlement)
			// before reserve reads and guards this exact transport head.
			select {
			case <-b.wake[s]:
			default:
			}
			claim, retryWait, err := b.reserve(ctx, r, l, s.Partition, owner, &f)
			if err != nil {
				return err
			}
			if claim != nil {
				result, err := b.send(ctx, r, claim)
				if errors.Is(err, ErrStale) {
					slog.Warn("stale Push attempt", "group", s.Group, "partition", s.Partition,
						"attempt", claim.delivery.Attempt, "conflicts", claim.pushLease.conflicts)
				}
				if err != nil && !errors.Is(err, ErrStale) {
					return err
				}
				// Only the confirmed KV decision can retire this offset.
				if err == nil && result.SettledNext > f.Offset {
					break
				}
				continue
			}
			delay = retryWait
		}
		if delay == 0 {
			// Pull or a Push with no known retry deadline. Check for a
			// settlement by another invocation before waiting.
			c, err := cursorFor(b.transaction(ctx), s)
			if err != nil {
				return err
			}
			if c.Next > f.Offset {
				break
			}
			if c.Next != f.Offset || c.ID == "" {
				return errInvariant
			}
			delay = 500 * time.Millisecond
		}
		// Wake promptly for local completions. Periodically recheck KV for
		// settlements committed by another instance or a lost notification.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.wake[s]:
		case <-time.After(delay):
		}
	}
	if err = b.store.Ack(ctx, s, owner, f.Token); err != nil {
		info, inspectErr := b.store.Inspect(ctx, s)
		if inspectErr == nil && info.Next > f.Offset {
			return nil
		}
		return err
	}
	return nil
}

func (b *Broker) send(ctx context.Context, r route, res *reservation) (*pb.HistoryRecord, error) {
	l := res.pushLease
	dispatchAt := time.Now()
	start := max(b.now(), l.floor)
	if !l.live(dispatchAt, start) {
		return nil, ErrStale
	}
	budget := min(r.pushTimeout.Milliseconds(), res.delivery.Deadline-start)
	sendBy := dispatchAt.Add(time.Duration(budget) * time.Millisecond)
	res.delivery.PushDeadline = start + budget
	body, err := (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(res.delivery)
	if err != nil || len(body) > 512<<10 {
		return nil, errInvariant
	}
	encodedAt := time.Now()
	now := max(start, b.now())
	remaining := res.delivery.PushDeadline - now
	if remaining <= 0 || !l.live(encodedAt, now) {
		return nil, ErrStale
	}
	// Neither request encoding nor a clock rollback can add time to the
	// original request timeout or the remaining reservation.
	if end := encodedAt.Add(time.Duration(remaining) * time.Millisecond); end.Before(sendBy) {
		sendBy = end
	}
	if l.until.Before(sendBy) {
		sendBy = l.until
	}
	sendCtx, cancel := context.WithDeadline(ctx, sendBy)
	if err := sendCtx.Err(); err != nil {
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrStale
	}
	started := time.Now()
	status, sendErr := r.push.Send(sendCtx, body)
	observedAt := time.Now()
	observed := max(now, b.now())
	late := observed >= res.delivery.PushDeadline || !time.Now().Before(sendBy) || sendCtx.Err() != nil
	cancel()
	o := outcome{receipt: res.receipt, nonce: res.nonce, status: uint32(status), observed: observed, pushLease: l}
	if late || status == 0 || sendErr != nil && status >= 200 && status < 300 {
		o.reason = pb.Reason_REASON_TRANSPORT_UNKNOWN
	} else if status < 200 || status >= 300 {
		o.reason = pb.Reason_REASON_HTTP_REJECTED
	}
	if b.metrics != nil {
		b.metrics.observePush(r.group, status, o.reason, time.Since(started))
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if !l.live(observedAt, observed) {
		return nil, ErrStale
	}
	return b.settle(ctx, r, o)
}
