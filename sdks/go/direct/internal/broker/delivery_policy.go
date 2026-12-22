package broker

import (
	"errors"
	"math/rand/v2"
	"time"
)

const DefaultPushTimeout = 10 * time.Second

func ValidPushTimeout(d time.Duration) bool {
	return d >= time.Second && d <= 20*time.Second && d%time.Millisecond == 0
}

// RetryPolicy applies independently to each original and redrive cycle.
type RetryPolicy struct {
	MaxAttempts                uint32
	InitialBackoff, MaxBackoff time.Duration
	Multiplier                 uint32
	Jitter                     bool
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 5, InitialBackoff: time.Second, MaxBackoff: 8 * time.Second, Multiplier: 2}
}

func validInterval(d time.Duration) bool {
	return d >= time.Millisecond && d <= 24*time.Hour && d%time.Millisecond == 0
}

func ValidRetryPolicy(p RetryPolicy) bool {
	return 1 <= p.MaxAttempts && p.MaxAttempts <= 32 &&
		validInterval(p.InitialBackoff) && validInterval(p.MaxBackoff) && p.InitialBackoff <= p.MaxBackoff &&
		1 <= p.Multiplier && p.Multiplier <= 16
}

func deliveryRoute(topic string, s Subscription) (route, error) {
	if s.Retry == (RetryPolicy{}) {
		s.Retry = DefaultRetryPolicy()
	}
	if s.Push != nil && s.PushTimeout == 0 {
		s.PushTimeout = DefaultPushTimeout
	}
	if !ValidRetryPolicy(s.Retry) || s.MaxInFlight > 512 || (s.MinInterval != 0 && !validInterval(s.MinInterval)) ||
		s.MaxContinuations > 65535 || (s.Push == nil && (s.PushTimeout != 0 || s.MaxContinuations != 0)) ||
		(s.Push != nil && !ValidPushTimeout(s.PushTimeout)) {
		return route{}, errors.New("invalid Subscription delivery policy")
	}
	return route{topic: topic, group: s.Name, retry: s.RedriveTopic, partitions: s.Partitions, push: s.Push,
		policy: s.Retry, maxContinuations: s.MaxContinuations, maxInFlight: s.MaxInFlight, minInterval: s.MinInterval, pushTimeout: s.PushTimeout}, nil
}

// Compute from the base, never the last random sample. Multiplication is
// bounded by the configured maximum (one day in milliseconds) times 16.
func (p RetryPolicy) delay(attempt uint32) int64 {
	base, limit := p.InitialBackoff.Milliseconds(), p.MaxBackoff.Milliseconds()
	for i := uint32(1); i < attempt && base < limit; i++ {
		base = min(limit, base*int64(p.Multiplier))
	}
	if p.Jitter {
		base -= rand.Int64N(base/2 + 1)
	}
	return base
}

func (x *lifecycle) elapsed(now int64) bool { return x.TTL != 0 && now >= x.TTL }

func (x *lifecycle) capped(now, delay int64) (int64, error) {
	if x.TTL > now && x.TTL-now <= delay {
		return x.TTL, nil
	}
	return deadline(now, delay)
}
