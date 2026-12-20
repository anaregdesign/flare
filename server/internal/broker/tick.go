package broker

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"time"

	pb "github.com/anaregdesign/flare/pb/flare/v1"
)

const tickType = "flare.tick.v1"
const tickPrefix = tickType + "/"

type tickSource struct {
	interval   time.Duration
	credential [sha256.Size]byte
}

func ValidTickInterval(d time.Duration) bool {
	return d >= time.Second && d <= 24*time.Hour && d%time.Second == 0
}

// Every replica produces identical bytes for this Topic and UTC slot.
// The ordinary Publish decision handles races and same-slot restarts.
func (s tickSource) message(topic string, startMS int64) *pb.Message {
	seconds := int64(s.interval / time.Second)
	return &pb.Message{
		Topic: topic, Id: fmt.Sprintf("%s%d/%d", tickPrefix, seconds, startMS/1000),
		Source: "flare", Type: tickType, ContentType: "application/json",
		Data: fmt.Appendf(nil, `{"interval_seconds":%d,"slot_start_ms":%d}`, seconds, startMS),
	}
}

// Only the current slot is useful for reconciliation. Never queue a backlog
// of missed timer firings or retry an uncertain decision under a new ID.
func (b *Broker) runTicks(ctx context.Context, topic string, s tickSource) {
	step := s.interval.Milliseconds()
	last := int64(-1)
	for ctx.Err() == nil {
		now := b.now()
		start := now - now%step
		if now > 0 && start > last {
			last = start
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			_, err := b.publish(attempt, b.grants[s.credential], s.message(topic, start))
			cancel()
			if err != nil && ctx.Err() == nil {
				if b.metrics != nil {
					b.metrics.tickFailures.WithLabelValues(topic).Inc()
				}
				slog.Warn("periodic publication unconfirmed", "topic", topic)
			}
			continue // Recompute the current slot after a slow Publish.
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(step-now%step) * time.Millisecond):
		}
	}
}
