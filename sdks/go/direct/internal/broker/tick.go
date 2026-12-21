package broker

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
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

// Only the current slot is useful for reconciliation. Never queue a backlog
// of missed timer firings or retry an uncertain decision under a new ID.
func (b *Broker) tickStep(grant access) func(context.Context) workerpool.Result {
	step := grant.tickInterval.Milliseconds()
	last := int64(-1)
	return func(ctx context.Context) workerpool.Result {
		now := b.now()
		start := now - now%step
		if now > 0 && start > last {
			last = start
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			_, err := b.publish(attempt, grant, grant.tickMessage(start))
			cancel()
			if err != nil && ctx.Err() == nil {
				if b.metrics != nil {
					b.metrics.tickFailures.WithLabelValues(grant.publisher).Inc()
				}
				slog.Warn("periodic publication unconfirmed", "topic", grant.publisher)
			}
			return workerpool.Result{More: true} // Recompute the current slot after a slow Publish.
		}
		return after(time.Duration(step-now%step) * time.Millisecond)
	}
}
