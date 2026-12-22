package broker

import (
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

func validSet(n int) bool { return n > 0 && uint64(n) <= 4294967295 }

// RegisterReceiver runs once after the per-scope tasks have been registered.
// Member indexes stay stable over reconnects in the same worker run.
func RegisterReceiver(pool *workerpool.Pool, brokers map[string]*Broker, open storage.OpenReceiver, register func(workerpool.Task) error) error {
	r := &receiver{pool: pool, open: open, backoff: 250 * time.Millisecond}
	for _, name := range slices.Sorted(maps.Keys(brokers)) {
		r.assignments = append(r.assignments, brokers[name].assignments...)
	}
	if open == nil || !validSet(len(r.assignments)) {
		return storage.ErrInvalidReceiver
	}
	return register(workerpool.Task{ID: "whistle/receiver", Path: []string{"whistle", "receiver"}, Cost: workerpool.Cost{Receivers: 1, Bytes: 8 << 20}, Step: r.run})
}

func positions(all []*assignment) []storage.Member {
	out := make([]storage.Member, len(all))
	for i, a := range all {
		out[i] = storage.Member{Keyspace: storage.Keyspace(a.b.namespace), Scope: a.scope, Owner: a.owner, Incarnation: a.b.meta.Incarnation, RoutingRevision: a.b.bindings[a.scope.Topic].Revision}
	}
	return out
}
func inspect(ctx context.Context, all []*assignment, members []storage.Member) ([]storage.Progress, error) {
	if control := all[0].b.control; control != nil {
		return control.Inspect(ctx, members)
	}
	out := make([]storage.Progress, len(all))
	for i, a := range all {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p, err := a.b.store.Inspect(ctx, a.scope)
		if err != nil {
			return nil, err
		}
		out[i] = p
	}
	return out, nil
}
func (r *receiver) start(ctx context.Context) (storage.Receiver, error) {
	members := positions(r.assignments)
	states, err := inspect(ctx, r.assignments, members)
	if err != nil {
		return nil, err
	}
	if len(states) != len(members) {
		return nil, storage.ErrUnavailable
	}
	for i, p := range states {
		if p.Managed && p.Assigned != members[i].Owner {
			return nil, storage.ErrAssignmentChanged
		}
		members[i].Incarnation = p.Incarnation
		members[i].Epoch = p.Epoch
		members[i].Generation = p.Generation
	}
	for i, a := range r.assignments {
		a.attempted = true
		a.generation = members[i].Generation
	}
	return r.open(ctx, members)
}
func (r *receiver) retry(ctx context.Context, err error) workerpool.Result {
	if ctx.Err() != nil {
		return workerpool.Result{}
	}
	if errors.Is(err, storage.ErrInvalidReceiver) {
		return workerpool.Result{Err: err}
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
	// Quiesce interrupts the receive wait. A bind already admitted in the
	// member task retains its own cancellation and time budget.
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
	control := r.assignments[0].b.control
	if control == nil {
		return r.receive(read)
	}
	watcher, err := control.Watch(read, positions(r.assignments))
	if err != nil {
		return r.retry(read, err)
	}

	type update struct {
		indices []int
		err     error
	}
	updates := make(chan update)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			ids, err := watcher.Receive()
			select {
			case updates <- update{ids, err}:
			case <-read.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() { cancel(); _ = watcher.Close(); <-done }()
	var previous []*assignment
	var stopped <-chan workerpool.Result
	var stop context.CancelFunc
	finish := func() {
		if stop != nil {
			stop()
			<-stopped
			stop = nil
			stopped = nil
		}
	}
	defer func() {
		finish()
		for _, a := range previous {
			a.disabled.Store(true)
		}
	}()
	for {
		select {
		case <-read.Done():
			return workerpool.Result{}
		case result := <-stopped:
			stop()
			stop = nil
			return result
		case change := <-updates:
			if change.err != nil {
				return r.retry(read, change.err)
			}
			active, err := allocation(r.assignments, change.indices)
			if err != nil {
				return workerpool.Result{Err: err}
			}
			if slices.Equal(previous, active) {
				continue
			}
			// Revoke only removed members. Keep the durable and in-memory
			// attempt of an unchanged member through replacement of the wire.
			keep := make(map[*assignment]bool, len(active))
			for _, a := range active {
				keep[a] = true
			}
			for _, a := range previous {
				if !keep[a] {
					a.disabled.Store(true)
					if a.head.Load() != nil {
						a.b.signal(a.scope)
					}
				}
			}
			finish()
			previous = active
			for _, a := range active {
				a.disabled.Store(false)
			}
			if len(active) == 0 {
				continue
			}
			stop, stopped = r.runSelection(read, active)
		}
	}
}

// runSelection starts one immutable selection. The owner must call cancel
// and join the result before starting another wire or releasing assignments.
func (r *receiver) runSelection(ctx context.Context, active []*assignment) (context.CancelFunc, <-chan workerpool.Result) {
	current := &receiver{pool: r.pool, open: r.open, assignments: interleave(active), backoff: r.backoff}
	child, cancel := context.WithCancel(ctx)
	stopped := make(chan workerpool.Result, 1)
	go func() { stopped <- current.receive(child) }()
	return cancel, stopped
}

// The SDK grants at most eight frames in index order. Adjacent partitions
// often share a physical destination. Transpose the selection so a run of
// grants samples independent regions, with no topology or discovery API.
// The resulting indexes are private to this one immutable wire selection.
func wireSlot(width, index int) int {
	return index%width*8 + index/width
}

func wireOrder(n int) []int {
	width := (n + 7) / 8
	slots := make([]int, 8*width)
	for i := range n {
		slots[wireSlot(width, i)] = i + 1 // zero marks an empty cell
	}
	order := slots[:0]
	for _, v := range slots {
		if v > 0 {
			order = append(order, v-1)
		}
	}
	return order
}

func interleave(active []*assignment) []*assignment {
	out := make([]*assignment, len(active))
	for i, j := range wireOrder(len(active)) {
		out[i] = active[j]
	}
	return out
}

func validIndex(size, prev, i int) bool { return prev <= i && i < size }
func allocation(all []*assignment, indices []int) ([]*assignment, error) {
	if len(indices) > len(all) {
		return nil, storage.ErrInvalidReceiver
	}
	active := make([]*assignment, len(indices))
	prev := 0
	for i, j := range indices {
		if !validIndex(len(all), prev, j) {
			return nil, storage.ErrInvalidReceiver
		}
		active[i] = all[j]
		prev = j + 1
	}
	return active, nil
}
func (r *receiver) receive(parent context.Context) workerpool.Result {
	read, cancel := context.WithCancel(parent)
	defer cancel()
	stream, err := r.start(read)
	if err != nil {
		return r.retry(read, err)
	}
	defer func() {
		cancel()
		for _, a := range r.assignments {
			// Detach queued bodies. An admitted bind owns its own body
			// and must finish before we drop the last resume hook.
			a.mu.Lock()
			pending, binding := a.pending, a.binding
			a.pending = nil
			a.mu.Unlock()
			if pending != nil {
				pending.Park()
			}
			if binding != nil {
				<-binding
			}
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
		if err := r.handle(read, stream, d); err != nil {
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

func (r *receiver) handle(read context.Context, stream storage.Receiver, d *storage.Delivery) error {
	if d == nil || d.Index < 0 || d.Index >= len(r.assignments) {
		if d != nil && d.Release != nil {
			d.Release()
		}
		return errMember
	}
	a := r.assignments[d.Index]
	if d.Err != nil {
		// The SDK treats a resource refusal as terminal for this one
		// member. Reopen under backoff, preserving durable work and pins.
		if errors.Is(d.Err, storage.ErrFull) || errors.Is(d.Err, storage.ErrUnavailable) {
			return d.Err
		}
		if !errors.Is(d.Err, storage.ErrAssignmentChanged) {
			return errMember
		}
		p, err := a.b.store.Inspect(read, a.scope)
		if err != nil {
			return err
		}
		if p.Generation != a.generation || p.Managed && p.Assigned != a.owner {
			return storage.ErrAssignmentChanged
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
	if a.pending != nil || a.binding != nil {
		a.mu.Unlock()
		d.Park()
		return errMember
	}
	// Keep credit until the member's own Camp task finishes binding.
	// A slow storage operation must never stall the shared reader.
	a.pending = d
	a.mu.Unlock()
	a.b.signal(a.scope)
	return nil
}
