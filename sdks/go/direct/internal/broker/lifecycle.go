package broker

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"github.com/anaregdesign/hitch/sdk"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

type cursor struct {
	Next      uint64
	ID        string
	Transport []byte
}

func cursorFor(tx *transaction, s storage.Scope) (*cursor, error) {
	c, err := read[cursor](tx, laneKey(s))
	if c == nil && err == nil {
		c = &cursor{}
	}
	return c, err
}
func bodyKey(id, group string) string { return "body/" + ref(id, group) }
func payload(tx *transaction, id, group string) (*pb.Message, error) {
	body, err := tx.get(bodyKey(id, group))
	if err != nil {
		return nil, err
	}
	if body == nil {
		// Settlement or Discard may have removed the body after our first
		// read. Let a stale snapshot retry against the winning decision.
		if _, err := tx.get(rowKey(id, group)); err != nil {
			return nil, err
		}
		return nil, errInvariant
	}
	var m pb.Message
	if proto.Unmarshal(body, &m) != nil || !validMessage(&m) {
		return nil, errInvariant
	}
	return &m, nil
}

type lifecycle struct {
	ID, Group                                    string
	Origin                                       *pb.Origin
	Lane                                         pb.Lane
	Partition                                    uint32
	Transport                                    []byte
	Offset, Cycle, Revision                      uint64
	State                                        pb.State
	Attempt                                      uint32
	Checkpoint                                   uint64 `json:",omitempty"`
	Continued                                    uint32 `json:",omitempty"`
	Failures                                     uint32 `json:",omitempty"`
	Delivery, Dead                               string
	Clock, Reserved, Deadline, Due, Expires, TTL int64
	Owner, Verifier                              []byte
	BodyRevision                                 []byte `json:",omitempty"`
}

// A disabled subscription keeps its original storage format, where the
// attempt alone counts failures on the waiting head. Enabled rows must
// balance all charges and continuations plus the one possible open lease.
func (x *lifecycle) hasBudget(r route, open uint32) bool {
	if r.maxContinuations == 0 {
		return x.Continued == 0 && x.Failures == 0 && x.Checkpoint == 0 && x.Attempt >= open && x.Attempt-open < r.policy.MaxAttempts
	}
	return x.Continued <= r.maxContinuations && x.Checkpoint >= uint64(x.Continued) && x.Failures < r.policy.MaxAttempts &&
		x.Attempt == x.Continued+x.Failures+open
}

func (x *lifecycle) record(r route) *pb.HistoryRecord {
	mode := pb.Mode_MODE_PULL
	if r.push != nil {
		mode = pb.Mode_MODE_PUSH
	}
	return &pb.HistoryRecord{PublicationId: x.ID, Origin: x.Origin, Subscription: x.Group, Lane: x.Lane, Partition: x.Partition, Offset: x.Offset, TransportEventId: x.Transport, Cycle: x.Cycle, Attempt: x.Attempt, DeliveryId: x.Delivery, Checkpoint: x.Checkpoint, ContinuationCount: x.Continued, FailureCount: x.Failures, Mode: mode, ReservedAt: x.Reserved, Deadline: x.Deadline, Outcome: x.State, RetryAt: x.Due, DeadLetterId: x.Dead, RecordedAt: x.Clock}
}
func (x *lifecycle) append(tx *transaction, h *pb.HistoryRecord) {
	if x.Revision == math.MaxUint64 {
		tx.err = errInvariant
		return
	}
	x.Revision++
	h.Revision = x.Revision
	tx.put(historyPrefix(x.ID, x.Group)+"h/"+serial(x.Revision), h)
}
func (x *lifecycle) finish(tx *transaction) error {
	end, err := deadline(x.Clock, retention)
	if err != nil {
		return err
	}
	x.Expires = end
	key := bodyKey(x.ID, x.Group)
	// A reservation read and guarded the immutable body. Delete only
	// that revision, without fetching the whole payload again. Discard
	// has no active reservation and obtains its guard through remove.
	if len(x.BodyRevision) != 0 {
		tx.change.Expected[key] = x.BodyRevision
	}
	tx.remove(key)
	tx.put(dueKey("history-gc", end, ref(x.ID, x.Group)), workRef{x.ID, x.Group})
	return nil
}

type workRef struct{ ID, Group string }

type reservation struct {
	delivery  *pb.Delivery
	receipt   *pb.Receipt
	nonce     []byte
	pushLease *pushLease
}

// Caller-specific evidence is deliberately separate from delivery_id. Two
// contenders observing the same attempt number cannot both dispatch it.
func (b *Broker) reserve(ctx context.Context, r route, l pb.Lane, p uint32, consumer string, head *storage.Frame) (*reservation, time.Duration, error) {
	return b.reserveBefore(ctx, r, l, p, consumer, head, time.Time{})
}

func (b *Broker) reserveBefore(ctx context.Context, r route, l pb.Lane, p uint32, consumer string, head *storage.Frame, until time.Time) (*reservation, time.Duration, error) {
	claim, wait, _, err := b.reserveObserved(ctx, r, l, p, consumer, head, until)
	return claim, wait, err
}

func reusableObservation(checks, writes int, failed bool) bool {
	return checks == 1 && writes == 0 && !failed
}

func (b *Broker) reserveObserved(ctx context.Context, r route, l pb.Lane, p uint32, consumer string, head *storage.Frame, until time.Time) (*reservation, time.Duration, *cursor, error) {
	scope := r.lane(l, p)
	nonce := randomBytes()
	proof := hash(nonce)
	token := randomBytes()
	var deliveryID string
	var claim *reservation
	var elapsed bool
	var retryWait time.Duration
	var observed *cursor
	checks := 0
	err := b.updateBefore(ctx, until, func(tx *transaction) (err error) {
		checks++
		observed = nil
		defer func() {
			if !reusableObservation(checks, len(tx.change.Writes), err != nil || tx.err != nil) {
				observed = nil
			}
		}()
		claim, retryWait, elapsed = nil, 0, false
		c, err := cursorFor(tx, scope)
		observed = c
		if err != nil || c.ID == "" {
			return err
		}
		if head != nil && (head.Offset != c.Next || !bytes.Equal(head.ID, c.Transport)) {
			return nil
		}
		x, err := read[lifecycle](tx, rowKey(c.ID, r.group))
		if err != nil {
			return err
		}
		if x == nil || x.Offset != c.Next || x.ID != c.ID || x.Group != r.group || !bytes.Equal(x.Transport, c.Transport) || x.Lane != l || x.Partition != p {
			return storage.ErrConflict
		}
		var selected time.Time
		if r.push != nil {
			selected = time.Now()
		}
		now := max(b.now(), x.Clock)
		if x.State == active {
			return nil
		}
		if x.elapsed(now) {
			elapsed = true
			return x.expireIdle(tx, r, c, now)
		}
		if x.Due > now {
			if x.State == waiting {
				// A later reservation in another lane can establish expiry
				// even while the lifecycle clock is behind the retry time.
				// It cannot make a live retry eligible early.
				if x.TTL != 0 {
					s, err := flowFor(tx, r)
					if err != nil {
						return err
					}
					if x.elapsed(s.Clock) {
						elapsed = true
						return x.expireIdle(tx, r, c, s.Clock)
					}
				}
				// Recheck long delays in case clocks move or a different
				// replica advances the cursor. Bound before conversion.
				const maxRecheck = 2 * time.Second
				retryWait = time.Duration(min(x.Due-now, maxRecheck.Milliseconds())) * time.Millisecond
			}
			return nil
		}
		if (x.State != ready && x.State != waiting) || !x.hasBudget(r, 0) {
			return errInvariant
		}
		now, retryWait, err = reserveFlow(tx, r, now, x.TTL)
		if err != nil || now == 0 {
			return err
		}
		if x.elapsed(now) {
			elapsed = true
			return x.expireIdle(tx, r, c, now)
		}
		msg, err := payload(tx, x.ID, x.Group)
		if err != nil {
			return err
		}
		x.BodyRevision = tx.change.Expected[bodyKey(x.ID, x.Group)]
		end, err := x.capped(now, lease)
		if err != nil {
			return err
		}
		key := ref(x.ID, x.Group)
		if x.Due != 0 {
			tx.remove(dueKey("retry", x.Due, key))
		}
		x.State, x.Due, x.Clock, x.Reserved, x.Deadline = active, 0, now, now, end
		x.Attempt++
		identity := binary.BigEndian.AppendUint64(composite(x.ID, x.Group), x.Cycle)
		deliveryID = enc(binary.BigEndian.AppendUint32(identity, x.Attempt))
		x.Owner, x.Delivery = proof, deliveryID
		rec := &pb.Receipt{Namespace: b.namespace, PublicationId: x.ID, Subscription: x.Group, Lane: l, Partition: p, Cycle: x.Cycle, Consumer: consumer, DeliveryId: deliveryID, AckToken: token}
		if r.push == nil {
			x.Verifier = receiptHash(rec)
		}
		x.append(tx, x.record(r))
		tx.put(rowKey(x.ID, x.Group), x)
		tx.put(dueKey("lease", end, key), workRef{x.ID, x.Group})
		claim = &reservation{
			delivery: &pb.Delivery{Namespace: b.namespace,
				Message: msg, PublicationId: x.ID, Origin: x.Origin, Subscription: x.Group,
				Lane: l, Partition: p, TransportEventId: x.Transport, Offset: x.Offset,
				Cycle: x.Cycle, Attempt: x.Attempt, DeliveryId: x.Delivery, Deadline: end,
			},
			receipt: rec, nonce: nonce,
		}
		if r.push != nil {
			claim.pushLease = &pushLease{broker: b, checkpoint: x.Checkpoint,
				deadline: end, floor: now,
				until: selected.Add(time.Duration(end-now) * time.Millisecond),
			}
		}
		return nil
	})
	if elapsed && err == nil {
		b.notifyElapsed(r, l, p)
	}
	if claim == nil || err != nil && !errors.Is(err, storage.ErrUnknown) {
		if err != nil {
			observed = nil
		}
		return nil, retryWait, observed, err
	}
	// Also fence an invocation stalled between selection and a successful Apply.
	x, checkErr := read[lifecycle](b.transaction(ctx), rowKey(claim.delivery.PublicationId, r.group))
	if checkErr != nil {
		return nil, 0, nil, checkErr
	}
	if x == nil || x.State != active || x.Delivery != deliveryID || subtle.ConstantTimeCompare(x.Owner, proof) != 1 {
		return nil, 0, nil, err
	}
	checkedAt := time.Now()
	checked := b.now()
	if checked >= x.Deadline {
		return nil, 0, nil, err
	}
	if l := claim.pushLease; l != nil && (l.deadline != x.Deadline || !l.live(checkedAt, max(checked, x.Clock))) {
		return nil, 0, nil, err
	}
	if b.metrics != nil {
		b.metrics.reservations.WithLabelValues(r.group, laneLabel(l)).Inc()
	}
	return claim, 0, nil, nil
}

func receiptHash(rec *pb.Receipt) []byte {
	data, err := wire.Marshal(rec)
	if err != nil {
		return nil
	}
	return hash(data)
}

func (b *Broker) Pull(ctx context.Context, caller string, req *pb.PullRequest) (*pb.PullResponse, error) {
	r, ok := b.routes[req.Subscription]
	a := b.auth(caller).groups[req.Subscription]
	if !ok || !a.consume || a.group != r.group || r.push != nil {
		return nil, ErrDenied
	}
	if r.check(req.Lane, req.Partition) != nil || !sdk.ValidKeyspace(req.Consumer) {
		return nil, ErrInvalid
	}
	notify := b.pullReady[r.lane(req.Lane, req.Partition)]
	until := time.Now().Add(15 * time.Second)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if time.Until(until) <= 0 {
			if b.metrics != nil {
				b.metrics.pullResponses.WithLabelValues("empty").Inc()
			}
			return &pb.PullResponse{}, nil
		}
		// Drain only before reading the cursor. A bind racing the read
		// leaves a buffered hint even if the caller has yet to wait.
		select {
		case <-notify:
		default:
		}
		claim, delay, err := b.reserveBefore(ctx, r, req.Lane, req.Partition, req.Consumer, nil, until)
		if errors.Is(err, errPollElapsed) {
			continue // The loop checks caller cancellation before returning empty.
		}
		if err != nil {
			return nil, err
		}
		if claim != nil {
			if b.metrics != nil {
				b.metrics.pullResponses.WithLabelValues("delivered").Inc()
			}
			return &pb.PullResponse{Delivery: claim.delivery, Receipt: claim.receipt}, nil
		}
		if delay == 0 {
			// An absent or active head can change at any time.
			delay = 200 * time.Millisecond
		}
		b.waitPull(ctx, notify, min(delay, time.Until(until)))
	}
}

// Time only the polling pause, excluding storage calls and conflict backoff.
func (b *Broker) waitPull(ctx context.Context, notify <-chan struct{}, delay time.Duration) {
	if b.metrics != nil {
		defer b.metrics.observePullWait(time.Now())
	}
	select {
	case <-notify:
	case <-ctx.Done():
	case <-time.After(delay):
	}
}

type outcome struct {
	receipt   *pb.Receipt
	nonce     []byte
	reason    pb.Reason
	status    uint32
	marker    uint64
	expiry    int64      // Indexed deadline, zero for a client outcome.
	observed  int64      // Lower bound from the sender or expiry check.
	pushLease *pushLease // Local to the invocation that observed the HTTP result.
}

type savedDecision struct {
	Proof  []byte
	Result *pb.HistoryRecord
}

func (b *Broker) pullOwner(caller string, receipt *pb.Receipt) (route, error) {
	if receipt == nil || receipt.Namespace != b.namespace || len(receipt.AckToken) != 32 || !validID(receipt.PublicationId) || !validID(receipt.DeliveryId) || !sdk.ValidKeyspace(receipt.Consumer) {
		return route{}, ErrInvalid
	}
	a := b.auth(caller).groups[receipt.Subscription]
	r, ok := b.routes[receipt.Subscription]
	if !ok || !a.consume || a.group != r.group || r.push != nil {
		return route{}, ErrDenied
	}
	if r.check(receipt.Lane, receipt.Partition) != nil {
		return route{}, ErrInvalid
	}
	return r, nil
}
func (b *Broker) settlePull(ctx context.Context, caller string, receipt *pb.Receipt, reason pb.Reason) (*pb.HistoryRecord, error) {
	r, err := b.pullOwner(caller, receipt)
	if err != nil {
		return nil, err
	}
	return b.settle(ctx, r, outcome{receipt: receipt, reason: reason})
}
func (b *Broker) Ack(ctx context.Context, caller string, req *pb.AckRequest) (*pb.AckResponse, error) {
	h, err := b.settlePull(ctx, caller, req.Receipt, pb.Reason_REASON_UNSPECIFIED)
	if err != nil {
		return nil, err
	}
	return &pb.AckResponse{Disposition: h.Outcome, SettledNext: h.SettledNext}, nil
}
func (b *Broker) Nack(ctx context.Context, caller string, req *pb.NackRequest) (*pb.NackResponse, error) {
	if req.ReasonCode < pb.Reason_REASON_RETRY_REQUESTED || req.ReasonCode > pb.Reason_REASON_INVALID_DATA {
		return nil, ErrInvalid
	}
	h, err := b.settlePull(ctx, caller, req.Receipt, req.ReasonCode)
	if err != nil {
		return nil, err
	}
	return &pb.NackResponse{Disposition: h.Outcome, SettledNext: h.SettledNext, RetryAt: h.RetryAt, DeadLetterId: h.DeadLetterId}, nil
}

func (b *Broker) settle(ctx context.Context, r route, o outcome) (*pb.HistoryRecord, error) {
	// A confirmed conflict stays inside updateSettlement. No new call can
	// reuse a Push response, including after an uncertain write or restart.
	if r.push != nil && o.expiry == 0 {
		l := o.pushLease
		if l == nil || l.broker != b || !l.decided.CompareAndSwap(false, true) {
			return nil, ErrStale
		}
	}
	rec := o.receipt
	id := rec.PublicationId
	key := rowKey(id, r.group)
	saved := historyPrefix(id, r.group) + "decision/" + rec.DeliveryId
	proof := receiptHash(rec)
	var result *pb.HistoryRecord
	var replay bool
	err := b.updateSettlement(ctx, o.pushLease, func(tx *transaction) error {
		result = nil
		x, err := read[lifecycle](tx, key)
		if err != nil {
			return err
		}
		if x == nil {
			return ErrMissing
		}
		sampledAt := time.Now()
		now := max(x.Clock, b.now(), o.observed)
		if l := o.pushLease; l != nil {
			if x.Deadline != l.deadline || !l.live(sampledAt, now) || x.elapsed(l.floor) {
				return ErrStale
			}
			now = l.floor
			// A forward jump during the lifecycle read may reduce the
			// budget for the remaining guards in this transaction.
			if end, ok := tx.ctx.Deadline(); ok && l.until.Before(end) {
				var cancel context.CancelFunc
				tx.ctx, cancel = context.WithDeadline(tx.ctx, l.until)
				defer cancel()
			}
		}
		if x.Expires != 0 && x.Expires <= now {
			return historyExpired(now)
		}
		current := x.State == active && x.Delivery == rec.DeliveryId && x.Cycle == rec.Cycle
		// An active attempt and its saved result cannot coexist. On first
		// closure tx.put guards absence. A racing winner forces a fresh
		// read of the lifecycle and authentication of the saved decision.
		// At the deadline we might return stale without an Apply. Look for
		// a winner that committed between the lifecycle read and that check.
		if r.push == nil && o.expiry == 0 && (!current || now >= x.Deadline) {
			previous, err := read[savedDecision](tx, saved)
			if err != nil {
				return err
			}
			if previous != nil {
				if subtle.ConstantTimeCompare(previous.Proof, proof) != 1 || previous.Result.ReasonCode != o.reason {
					return ErrStale
				}
				result, replay = previous.Result, true
				return nil
			}
		}
		if !current {
			return ErrStale
		}
		if !x.hasBudget(r, 1) {
			return errInvariant
		}
		if o.expiry != 0 {
			if o.expiry != x.Deadline || now < x.Deadline {
				return ErrStale
			}
		} else {
			if r.push == nil && subtle.ConstantTimeCompare(x.Verifier, proof) != 1 {
				return ErrStale
			}
			if r.push != nil && subtle.ConstantTimeCompare(x.Owner, hash(o.nonce)) != 1 {
				return ErrStale
			}
			if now >= x.Deadline {
				x.noteExpiry(tx, now)
				return nil
			}
		}
		c, err := x.head(tx, r)
		if err != nil {
			return err
		}
		if err = releaseFlow(tx, r); err != nil {
			return err
		}
		x.Clock = now
		tx.remove(dueKey("lease", x.Deadline, ref(id, r.group)))
		x.Owner = nil
		x.Verifier = nil
		more := o.expiry == 0 && o.reason == pb.Reason_REASON_HTTP_REJECTED && o.status == 409 &&
			r.maxContinuations > x.Continued && o.marker > x.Checkpoint
		// Failed attempts drive the budget and exponential delay. The attempt
		// itself only identifies this reservation and orders delivery IDs.
		failed := x.Attempt - x.Continued
		if r.maxContinuations != 0 && !more && !x.elapsed(now) && o.reason != pb.Reason_REASON_UNSPECIFIED {
			x.Failures = failed
		}
		switch {
		case x.elapsed(now):
			x.State = ttlExpired
			if err = x.finish(tx); err != nil {
				return err
			}
		case o.reason == pb.Reason_REASON_UNSPECIFIED:
			x.State = acknowledged
			if err = x.finish(tx); err != nil {
				return err
			}
		case more:
			x.Checkpoint = o.marker
			x.Continued++
			x.State, x.Due = waiting, now
			tx.put(dueKey("retry", x.Due, ref(id, r.group)), workRef{id, r.group})
		case failed == r.policy.MaxAttempts:
			x.State = held
			x.Dead = deadID(id, r.group, x.Cycle)
			dl := &pb.DeadLetter{DeadLetterId: x.Dead, PublicationId: id, Subscription: r.group, Cycle: x.Cycle, Origin: x.Origin, DeliveryId: x.Delivery, FailedAt: now, ReasonCode: o.reason, Revision: x.Revision + 1, State: held}
			tx.put(deadKey(dl), dl)
			tx.put(historyPrefix(id, r.group)+"dead/"+serial(x.Cycle), dl)
		default:
			x.State = waiting
			x.Due, err = x.capped(now, r.policy.delay(failed))
			if err != nil {
				return err
			}
			tx.put(dueKey("retry", x.Due, ref(id, r.group)), workRef{id, r.group})
		}
		x.BodyRevision = nil
		if x.State != waiting {
			if err = x.advance(tx, r, c); err != nil {
				return err
			}
		}
		h := x.record(r)
		h.ReasonCode, h.HttpStatus, h.FinishedAt, h.SettledNext = o.reason, o.status, now, c.Next
		if more {
			h.Outcome, h.ReasonCode = pb.State_STATE_CONTINUED, pb.Reason_REASON_UNSPECIFIED
		}
		if x.State == ttlExpired {
			h.ReasonCode = pb.Reason_REASON_TTL_EXPIRED
		}
		x.append(tx, h)
		if r.push == nil && o.expiry == 0 {
			tx.put(saved, savedDecision{proof, h})
		}
		tx.put(key, x)
		result, replay = h, false
		return nil
	})
	if r.maxContinuations != 0 && o.pushLease != nil && result != nil && errors.Is(err, storage.ErrUnknown) {
		// Resolve only the exact immutable decision. A later reservation could
		// already have replaced the lifecycle. Never retry an uncertain Apply.
		saved, readErr := read[pb.HistoryRecord](b.transaction(ctx), historyPrefix(id, r.group)+"h/"+serial(result.Revision))
		if readErr == nil && proto.Equal(saved, result) {
			err = nil
		}
	}
	if observed, expired := err.(historyExpired); expired {
		return nil, b.expire(ctx, id, r.group, int64(observed))
	}
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, ErrStale
	}
	b.signal(r.lane(rec.Lane, rec.Partition))
	if b.metrics != nil && !replay {
		b.metrics.settlements.WithLabelValues(r.group, laneLabel(rec.Lane), result.Outcome.String(), result.ReasonCode.String()).Inc()
	}
	return result, nil
}
