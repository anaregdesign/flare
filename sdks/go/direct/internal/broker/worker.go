package broker

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/camp/workerpool"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/encoding/protojson"
)

func (b *Broker) id(kind string) string {
	return "whistle/" + b.namespace + "/" + b.meta.Namespace + "/" + kind
}

func (b *Broker) scopeID(kind string, s storage.Scope) string {
	return fmt.Sprintf("%s/%s/%s/%d", b.id(kind), component(s.Group), component(s.Topic), s.Partition)
}
func (b *Broker) wake(id string) {
	if pool := b.pool.Load(); pool != nil {
		_ = pool.Wake(id)
	}
}
func (b *Broker) signal(s storage.Scope) { b.wake(b.scopeID("head", s)) }

// Register installs metadata only. Camp owns scheduling and all timers.
// Each task is serial. Each assignment retains just its stable Consumer
// and at most one head. Only members holding a credit may retain a body.
func (b *Broker) Register(pool *workerpool.Pool, register func(workerpool.Task) error, permits *PushPermits, sample bool) error {
	b.pool.Store(pool)
	add := func(id, kind string, cost workerpool.Cost, step func(context.Context) workerpool.Result) error {
		return register(workerpool.Task{ID: id, Path: []string{b.namespace, "whistle", kind, id}, Cost: cost, Step: step})
	}
	worker := workerpool.Cost{Workers: 1, Bytes: 2 << 20}
	if err := add(b.id("maintenance"), "maintenance", worker, b.maintenanceStep()); err != nil {
		return err
	}
	acquisitions := make(map[string]*acquisition)
	for _, g := range b.grants {
		for _, grant := range g.publishers {
			if grant.tickInterval > 0 {
				id := b.id("tick/" + grant.publisher)
				if grant.tickOnAssignment {
					acquisitions[grant.publisher] = &acquisition{wake: func() { b.wake(id) }}
				}
				if err := add(id, "tick", worker, b.tickStep(grant, acquisitions[grant.publisher])); err != nil {
					return err
				}
			}
		}
	}
	if sample && b.metrics != nil {
		idx := 0
		if err := add(b.id("sample"), "sample", workerpool.Cost{Controls: 1, Bytes: 1 << 20}, func(ctx context.Context) workerpool.Result {
			b.sampleQueue(ctx, b.scopes[idx])
			idx = (idx + 1) % len(b.scopes)
			return after(max(500*time.Millisecond, 15*time.Second/time.Duration(len(b.scopes))))
		}); err != nil {
			return err
		}
	}
	b.assignments = nil
	for _, scope := range b.scopes {
		a := &assignment{b: b, scope: scope, permits: permits, tick: acquisitions[scope.Topic], owner: "whistle-" + rand.Text()}
		if b.control != nil {
			a.owner = b.control.Consumer
			a.disabled.Store(true)
		}
		b.assignments = append(b.assignments, a)
		if err := add(b.scopeID("head", scope), "head", worker, a.progress); err != nil {
			return err
		}
	}
	return nil
}

type transportHead struct {
	bindErr  error
	delaying bool
	frame    storage.Frame
	settled  bool
}
type assignment struct {
	mu         sync.Mutex
	resume     func()
	binding    chan struct{}     // present only while the worker binds a credited frame
	pending    *storage.Delivery // owns one frame credit until bind or teardown
	b          *Broker
	scope      storage.Scope
	owner      string
	generation uint64
	disabled   atomic.Bool
	attempted  bool // receive task writes, cleanup reads only after join
	tick       *acquisition
	permits    *PushPermits
	head       atomic.Pointer[transportHead]
}

func after(d time.Duration) workerpool.Result { return workerpool.Result{Next: time.Now().Add(d)} }

func (a *assignment) retry(err error, d time.Duration) workerpool.Result {
	b, s := a.b, a.scope
	if b.metrics != nil {
		b.metrics.workerRetries.WithLabelValues(b.scopeLabels(s)...).Inc()
	}
	slog.Warn("retrying transport", "namespace", b.namespace, "topic", s.Topic, "group", s.Group, "partition", s.Partition, "delay", d, "cause", workerErrorClass(err))
	return workerpool.Result{More: true, RetryAt: time.Now().Add(d)}
}

// The per-member lock synchronizes the worker with set teardown. No other
// member uses this lock. The SDK keeps the frame alive until Park returns.
func (a *assignment) bindPending(ctx context.Context) workerpool.Result {
	a.mu.Lock()
	d := a.pending
	if d == nil {
		a.mu.Unlock()
		return workerpool.Result{}
	}
	a.pending = nil
	a.binding = make(chan struct{})
	a.mu.Unlock()
	bound, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	f := *d.Frame
	done, err := a.b.bind(bound, a.scope, f)
	h := &transportHead{settled: done, bindErr: err, frame: storage.Frame{ID: bytes.Clone(f.ID), Token: bytes.Clone(f.Token), Offset: f.Offset}}
	resume := d.Park()
	a.mu.Lock()
	a.resume = resume
	a.head.Store(h)
	close(a.binding)
	a.binding = nil
	a.mu.Unlock()
	return workerpool.Result{More: true}
}

func (a *assignment) progress(ctx context.Context) workerpool.Result {
	if a.disabled.Load() {
		a.unpark()
		return workerpool.Result{}
	}
	h := a.head.Load()
	if h == nil {
		return a.bindPending(ctx)
	}
	if h.bindErr != nil {
		if !h.delaying {
			h.delaying = true
			return a.retry(h.bindErr, 250*time.Millisecond)
		}
		a.unpark()
		return workerpool.Result{}
	}
	// Hold the worker and send budget before reserving a Push attempt.
	step, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	done, delay, err := a.advance(step, h)
	if err != nil || done {
		a.unpark()
		// A fenced ACK needs a new native token. Reacquire and recheck
		// the durable prefix instead of delaying the next head.
		if err != nil && !errors.Is(err, storage.ErrAssignmentChanged) {
			return a.retry(err, 250*time.Millisecond)
		}
		return workerpool.Result{}
	}
	return after(delay)
}

func (a *assignment) unpark() {
	if a.permits != nil {
		a.permits.forget(a)
	}
	a.mu.Lock()
	a.head.Store(nil)
	resume := a.resume
	a.resume = nil
	a.mu.Unlock()
	if resume != nil {
		resume()
	}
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

// One bounded application decision. Retry, Pull and remote settlement
// checks become deadlines, never sleeps while holding pool capacity.
func (a *assignment) advance(ctx context.Context, h *transportHead) (bool, time.Duration, error) {
	b, s, owner, f := a.b, a.scope, a.owner, h.frame
	r := b.routes[s.Group]
	var observed *cursor
	if !h.settled && r.push != nil {
		if a.permits != nil && !a.permits.try(a) {
			return a.retire(ctx, h, nil)
		}
		if a.permits != nil {
			defer a.permits.release()
		}
		claim, retryWait, c, err := b.reserveObserved(ctx, r, r.laneFor(s), s.Partition, owner, &f, time.Time{})
		observed = c
		if err != nil {
			return false, 0, err
		}
		if claim != nil {
			result, err := b.send(ctx, r, claim)
			if errors.Is(err, ErrStale) {
				return false, 0, nil
			}
			if err != nil {
				return false, 0, err
			}
			if result.SettledNext <= f.Offset {
				return false, 0, nil
			}
			h.settled = true
		} else if retryWait > 0 {
			return false, retryWait, nil
		}
	}
	return a.retire(ctx, h, observed)
}

func (a *assignment) retire(ctx context.Context, h *transportHead, c *cursor) (bool, time.Duration, error) {
	b, s, f := a.b, a.scope, h.frame
	if !h.settled {
		var err error
		if c == nil {
			c, err = cursorFor(b.transaction(ctx), s)
		}
		if err != nil {
			return false, 0, err
		}
		if c.Next == f.Offset && c.ID != "" {
			return false, 500 * time.Millisecond, nil
		}
		if c.Next <= f.Offset {
			return false, 0, errInvariant
		}
	}
	if err := b.store.Ack(ctx, s, a.owner, f.Token); err != nil {
		info, inspectErr := b.store.Inspect(ctx, s)
		if inspectErr != nil || info.Next <= f.Offset {
			return false, 0, err
		}
	}
	return true, 0, nil
}

func (b *Broker) send(ctx context.Context, r route, res *reservation) (*pb.HistoryRecord, error) {
	l := res.pushLease
	// The invocation that won the reservation may dispatch at most once.
	if l == nil || l.broker != b || !l.dispatched.CompareAndSwap(false, true) {
		return nil, ErrStale
	}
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
	var offer *uint64
	if r.maxContinuations != 0 {
		offer = &l.checkpoint
	}
	status, marker, sendErr := r.push.Send(sendCtx, body, offer)
	observedAt := time.Now()
	observed := max(now, b.now())
	late := observed >= res.delivery.PushDeadline || !time.Now().Before(sendBy) || sendCtx.Err() != nil
	cancel()
	o := outcome{receipt: res.receipt, nonce: res.nonce, status: uint32(status), observed: observed, pushLease: l}
	if late || status == 0 || sendErr != nil && status >= 200 && status < 300 {
		o.reason = pb.Reason_REASON_TRANSPORT_UNKNOWN
	} else if status < 200 || status >= 300 {
		o.reason = pb.Reason_REASON_HTTP_REJECTED
		if status == 409 && sendErr == nil && offer != nil {
			o.marker = marker
		}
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
