package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/camp/workerpool"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
)

const tickType = "whistle.tick.v1"
const tickPrefix = tickType + "/"

func ValidTickInterval(d time.Duration) bool {
	return d >= time.Second && d <= 24*time.Hour && d%time.Second == 0
}

func (a access) reservedTick(m *pb.Message) bool {
	return a.tickInterval > 0 && a.publisher == m.GetTopic() && strings.HasPrefix(m.GetId(), tickPrefix)
}

// Every replica produces identical bytes for this Topic and UTC slot.
// The ordinary Publish decision handles races and same-slot restarts.
func (a access) tickMessage(startMS int64) *pb.Message {
	seconds := int64(a.tickInterval / time.Second)
	return &pb.Message{
		Topic: a.publisher, Id: fmt.Sprintf("%s%d/%d", tickPrefix, seconds, startMS/1000),
		Source: "whistle", Type: tickType, ContentType: "application/json",
		Data: fmt.Appendf(nil, `{"interval_seconds":%d,"slot_start_ms":%d}`, seconds, startMS),
	}
}

// ValidateAcquisition keeps the epoch unambiguous in a Topic's producer ID.
// A redrive lane never originates an acquisition Tick.
func (t Topic) ValidateAcquisition() error {
	if t.TickOnAssignment && (t.TickInterval == 0 || len(t.Subscriptions) != 1 || t.Subscriptions[0].Partitions != 1 || t.Subscriptions[0].Push == nil) {
		return errors.New("tick_on_assignment requires tick_interval and one single-partition Push subscription")
	}
	return nil
}

type acquisition struct {
	epoch atomic.Uint64 // one serial source Receive writes, one serial tick task reads
	wake  func()
}

func (a *assignment) observe(epoch uint64) {
	if t := a.tick; t != nil && epoch > t.epoch.Load() {
		t.epoch.Store(epoch)
		if t.wake != nil {
			t.wake()
		}
	}
}

func (a access) acquisitionMessage(epoch uint64) *pb.Message {
	return &pb.Message{
		Topic: a.publisher, Id: fmt.Sprintf("%sassignment/%d", tickPrefix, epoch),
		Source: "whistle", Type: tickType, ContentType: "application/json",
		Data: fmt.Appendf(nil, `{"assignment_epoch":%d}`, epoch),
	}
}

// Only the current slot is useful for reconciliation. Never queue a backlog
// of missed timer firings or retry an uncertain decision under a new ID.
func (b *Broker) tickStep(grant access, tick *acquisition) func(context.Context) workerpool.Result {
	step := grant.tickInterval.Milliseconds()
	last := int64(-1)
	var emitted uint64
	// Alternate when both are due. A slow guarded Publish can cross a UTC
	// boundary on every call, and must not starve the acquisition signal.
	preferSignal := true
	return func(ctx context.Context) workerpool.Result {
		now := b.now()
		start := now - now%step
		var message *pb.Message
		var pending uint64
		if tick != nil {
			pending = tick.epoch.Load()
		}
		periodic := now > 0 && start > last
		switch {
		case pending > emitted && (!periodic || preferSignal):
			emitted = pending
			preferSignal = false
			message = grant.acquisitionMessage(pending)
		case periodic:
			last = start
			preferSignal = true
			message = grant.tickMessage(start)
		}
		if message != nil {
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			_, err := b.publish(attempt, grant, message)
			cancel()
			if err != nil && ctx.Err() == nil {
				if b.metrics != nil {
					b.metrics.tickFailures.WithLabelValues(grant.publisher).Inc()
				}
				slog.Warn("tick publication unconfirmed", "topic", grant.publisher)
			}
			return workerpool.Result{More: true} // Recompute the current slot after a slow Publish.
		}
		return after(time.Duration(step-now%step) * time.Millisecond)
	}
}
