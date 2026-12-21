package broker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/anaregdesign/camp/workerpool"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

type receiver struct {
	pool        *workerpool.Pool
	open        storage.OpenReceiver
	assignments []*assignment
	backoff     time.Duration
}

func validSet(n int) bool { return n > 0 && n <= 8192 }

// RegisterReceiver runs once after the per-scope tasks have been registered.
// Member indexes stay stable over reconnects in the same worker run.
func RegisterReceiver(pool *workerpool.Pool, brokers map[string]*Broker, open storage.OpenReceiver, register func(workerpool.Task) error) error {
	r := &receiver{pool: pool, open: open, backoff: 250 * time.Millisecond}
	for _, name := range slices.Sorted(maps.Keys(brokers)) {
		r.assignments = append(r.assignments, brokers[name].assignments...)
	}
	if open == nil || !validSet(len(r.assignments)) {
		return errors.New("invalid Whistle receiver configuration")
	}
	return register(workerpool.Task{ID: "whistle/receiver", Path: []string{"whistle", "receiver"}, Cost: workerpool.Cost{Receivers: 1, Bytes: 8 << 20}, Step: r.run})
}

func (r *receiver) start(ctx context.Context) (storage.Receiver, error) {
	members := make([]storage.Member, len(r.assignments))
	for i, a := range r.assignments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p, err := a.b.store.Inspect(ctx, a.scope)
		if err != nil {
			return nil, err
		}
		members[i] = storage.Member{Keyspace: storage.Keyspace(a.b.namespace), Scope: a.scope, Owner: a.owner, Incarnation: p.Incarnation, Epoch: p.Epoch}
	}
	for _, a := range r.assignments {
		a.attempted = true
	}
	return r.open(ctx, members)
}

func (r *receiver) retry(ctx context.Context, err error) workerpool.Result {
	if ctx.Err() != nil {
		return workerpool.Result{}
	}
	delay := r.backoff
	r.backoff = min(4*time.Second, delay*2)
	slog.Warn("reopening Whistle receiver", "delay", delay, "cause", workerErrorClass(err))
	return workerpool.Result{More: true, RetryAt: time.Now().Add(delay)}
}

var errMember = errors.New("invalid or terminal Whistle subscription member")

// Optional instrumentation attaches the wait to the Namespace of the
// received member. An entire set has no single Namespace to charge.
type receiveObserver interface {
	ObserveReceive(context.Context, time.Time, error)
}

func (r *receiver) run(ctx context.Context) workerpool.Result {
	// Only the receive wait must stop on Quiesce. A bind already admitted
	// under WithWorker retains the Step's own cancellation and time budget.
	read, cancel := context.WithCancel(ctx)
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		select {
		case <-r.pool.Quiescing():
			cancel()
		case <-read.Done():
		}
	}()
	defer func() { cancel(); <-joined }()
	stream, err := r.start(read)
	if err != nil {
		return r.retry(read, err)
	}
	defer func() {
		cancel()
		for _, a := range r.assignments {
			a.mu.Lock()
			a.resume = nil
			a.mu.Unlock()
		}
		_ = stream.Close()
	}()
	for read.Err() == nil {
		start := time.Now()
		d, err := stream.Receive()
		if err != nil {
			return r.retry(read, err)
		}
		if d != nil && d.Index >= 0 && d.Index < len(r.assignments) {
			if obs, ok := r.assignments[d.Index].b.store.(receiveObserver); ok {
				obs.ObserveReceive(read, start, d.Err)
			}
		}
		if err := r.handle(ctx, read, stream, d); err != nil {
			if read.Err() != nil {
				return workerpool.Result{}
			}
			if errors.Is(err, errMember) {
				return workerpool.Result{Err: err}
			}
			return r.retry(read, err)
		}
		r.backoff = 250 * time.Millisecond
	}
	return workerpool.Result{}
}

func (r *receiver) handle(ctx, read context.Context, stream storage.Receiver, d *storage.Delivery) error {
	if d == nil || d.Index < 0 || d.Index >= len(r.assignments) {
		if d != nil && d.Release != nil {
			d.Release()
		}
		return errMember
	}
	a := r.assignments[d.Index]
	if d.Err != nil {
		if !errors.Is(d.Err, storage.ErrAssignmentChanged) {
			return errMember
		}
		p, err := a.b.store.Inspect(read, a.scope)
		if err != nil {
			return err
		}
		return stream.Refresh(d.Index, p.Epoch)
	}
	a.observe(d.Epoch)
	if d.Frame == nil {
		d.Release()
		return nil
	}
	a.mu.Lock()
	if a.head.Load() != nil {
		// A replacement stream can present a head still being processed
		// locally. Resume from durable progress when that work finishes.
		a.resume = d.Park()
		a.mu.Unlock()
		return nil
	}
	a.mu.Unlock()
	admitted := false
	result := workerpool.WithWorker(ctx, func(worker context.Context) workerpool.Result {
		admitted = true
		bound, cancel := context.WithTimeout(worker, 5*time.Second)
		defer cancel()
		f := *d.Frame
		done, err := a.b.bind(bound, a.scope, f)
		h := &transportHead{settled: done, bindErr: err, frame: storage.Frame{ID: bytes.Clone(f.ID), Token: bytes.Clone(f.Token), Offset: f.Offset}}
		resume := d.Park()
		a.mu.Lock()
		a.resume = resume
		a.head.Store(h)
		a.mu.Unlock()
		a.b.signal(a.scope)
		return workerpool.Result{}
	})
	if !admitted {
		// The set is closing. Return the body even if worker admission
		// lost a race to Quiesce. No durable cursor was advanced.
		d.Park()
	}
	return result.Err
}
