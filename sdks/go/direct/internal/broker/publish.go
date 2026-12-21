package broker

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"time"

	"github.com/anaregdesign/hitch/sdk"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

type bucket struct {
	Serial uint64
	Clock  int64
}
type slot struct {
	ID                string
	Digest            []byte
	Admitted, Expires int64
}
type descriptor struct {
	Topic, MessageID  string
	Admitted, Expires int64
	Digest            []byte
	Origin            *pb.Origin
	Groups            []string
	Expired           map[string]bool

	// Schedule records the admission or promotion disposition. After
	// release each Subscription has its own lifecycle and retention.
	NotBefore, TTL, ReleasedAt int64    `json:",omitempty"`
	Schedule                   pb.State `json:",omitempty"`
	CanceledAt, HistoryEnd     int64    `json:",omitempty"`
	CanceledBy                 string   `json:",omitempty"`
}

var wire = proto.MarshalOptions{Deterministic: true}

func validMessage(m *pb.Message) bool {
	return sdk.ValidKeyspace(m.GetTopic()) && sdk.ValidKeyspace(m.GetId()) && m.NotBefore >= 0 && m.ExpiresAt >= 0 &&
		len(m.Data) > 0 && len(m.Data) <= 256<<10 && proto.Size(m)-len(m.Data) <= 16<<10 && len(m.ProtoReflect().GetUnknown()) == 0
}
func enqueue(tx *transaction, topic, key string, envelope *pb.Delivery, buf []byte) error {
	data, err := wire.MarshalAppend(buf, envelope)
	if err != nil || len(data) > 320<<10 {
		return ErrInvalid
	}
	tx.change.Publish = &storage.Publication{Topic: topic, Key: key, Payload: data}
	return nil
}

func (b *Broker) Publish(ctx context.Context, caller string, req *pb.PublishRequest) (*pb.PublishResponse, error) {
	m := req.GetMessage()
	grant := b.auth(caller).publishers[m.GetTopic()]
	if grant.reservedTick(m) {
		return nil, ErrInvalid
	}
	return b.publish(ctx, grant, m)
}

func publicationKeys(topic, id string) (byte, string, string) {
	n := hash(composite(topic, id))[0]
	return n, "bucket/" + serial(uint64(n)), "dedup/" + component(topic) + "/" + component(id)
}

func (s *slot) response(topic, id string, duplicate bool) *pb.PublishResponse {
	return &pb.PublishResponse{Topic: topic, Id: id, PublicationId: s.ID, AdmittedAt: s.Admitted, DedupExpiresAt: s.Expires, Duplicate: duplicate}
}

func (b *Broker) publish(ctx context.Context, grant access, m *pb.Message) (*pb.PublishResponse, error) {
	if !validMessage(m) {
		return nil, ErrInvalid
	}
	if grant.publisher != m.Topic {
		return nil, ErrDenied
	}
	// Reuse the digest input buffer for the envelope. The extra capacity
	// normally fits the publication ID and framing. MarshalAppend can grow it.
	payload, err := wire.MarshalAppend(make([]byte, 0, proto.Size(m)+64), m)
	if err != nil {
		return nil, ErrInvalid
	}
	digest := hash(payload)
	n, bucketKey, slotKey := publicationKeys(m.Topic, m.Id)
	// All decisions in a bucket update its clock. Avoid racing our own
	// writes, while retaining both KV guards for GC and other replicas.
	gate := b.publishGate[n]
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	var result *pb.PublishResponse
	var conflict bool
	err = b.update(ctx, func(tx *transaction) error {
		clock, err := read[bucket](tx, bucketKey)
		if err != nil {
			return err
		}
		if clock == nil {
			clock = &bucket{}
		}
		prior, err := read[slot](tx, slotKey)
		if err != nil {
			return err
		}
		now := max(clock.Clock, b.now())
		duplicate := prior != nil && prior.Expires > now
		// A live replay is still valid after cancellation or message expiry.
		if !duplicate && m.ExpiresAt != 0 && m.ExpiresAt <= max(now, m.NotBefore) {
			if prior != nil && clock.Clock < prior.Expires {
				clock.Clock = now
				tx.put(bucketKey, clock)
			}
			result = nil
			return nil
		}
		clock.Clock = now
		conflict = duplicate && !bytes.Equal(digest, prior.Digest)
		if !duplicate {
			if clock.Serial == math.MaxUint64 {
				return errInvariant
			}
			clock.Serial++
			id := b.meta.Namespace + "-" + enc(binary.BigEndian.AppendUint64([]byte{n}, clock.Serial))
			end, err := deadline(clock.Clock, window)
			if err != nil {
				return err
			}
			prior = &slot{id, digest, clock.Clock, end}
			tx.put(slotKey, prior)
			tx.put(dueKey("dedup-gc", end, id), expirySlot{slotKey, bucketKey, id})
			d := descriptor{Topic: m.Topic, MessageID: m.Id, Admitted: clock.Clock, Expires: end, Digest: digest,
				Groups: b.topics[m.Topic], Expired: map[string]bool{}, NotBefore: m.NotBefore, TTL: m.ExpiresAt}
			if m.NotBefore > clock.Clock {
				d.Schedule = pb.State_STATE_SCHEDULED
				tx.write(stagedKey(id), payload)
				tx.put(dueKey("schedule", m.NotBefore, id), id)
			} else {
				d.Schedule, d.ReleasedAt = pb.State_STATE_AWAITING_RELAY, clock.Clock
				// A retry with a regressed clock can stage a scheduled
				// message. Keep its encoded body immutable across attempts.
				var buf []byte
				if m.NotBefore == 0 {
					buf, payload = payload[:0], nil
				}
				if err = enqueue(tx, m.Topic, pk(id), &pb.Delivery{Message: m, PublicationId: id}, buf); err != nil {
					return err
				}
			}
			tx.put(pk(id), d)
		}
		tx.put(bucketKey, clock)
		result = prior.response(m.Topic, m.Id, duplicate)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, ErrInvalid
	}
	if b.metrics != nil {
		b.metrics.observePublication(m.Topic, result.Duplicate, conflict)
	}
	if conflict {
		return nil, ErrUsed
	}
	return result, nil
}

// bind associates a native frame with its durable lifecycle. An offset below
// the permanent watermark is cleanup only, even if its history is long gone.
func (b *Broker) bind(ctx context.Context, s storage.Scope, f storage.Frame) (bool, error) {
	if len(f.ID) != 32 || len(f.Token) != 32 || f.Offset == math.MaxUint64 || len(f.Payload) > 320<<10 {
		return false, errInvariant
	}
	var envelope pb.Delivery
	if proto.Unmarshal(f.Payload, &envelope) != nil || !validMessage(envelope.Message) || !validID(envelope.PublicationId) {
		return false, errInvariant
	}
	r := b.routes[s.Group]
	id := envelope.PublicationId
	msg := envelope.Message
	body, err := wire.Marshal(msg)
	if err != nil || msg.Topic != r.topic {
		return false, errInvariant
	}
	// Only the first normal binding writes the shared origin and event
	// index. Let overlapping local Groups read after that Apply, avoiding
	// conflicting writes of the same payload. A slow or failed sibling
	// cannot block progress indefinitely. Every Group still checks KV.
	if s.Topic == r.topic && len(b.topics[r.topic]) > 1 {
		done := make(chan struct{})
		if first, loaded := b.binding.LoadOrStore(id, done); loaded {
			select {
			case <-first.(chan struct{}):
			case <-time.After(200 * time.Millisecond):
			case <-ctx.Done():
				return false, ctx.Err()
			}
		} else {
			defer func() {
				b.binding.Delete(id)
				close(done)
			}()
		}
	}
	var settled, bound bool
	err = b.update(ctx, func(tx *transaction) error {
		bound = false
		c, err := cursorFor(tx, s)
		if err != nil {
			return err
		}
		settled = f.Offset < c.Next
		if settled {
			return nil
		}
		if f.Offset > c.Next {
			return errInvariant
		}
		if c.ID != "" {
			if c.ID != id || !bytes.Equal(c.Transport, f.ID) {
				return errInvariant
			}
			return nil
		}
		d, err := read[descriptor](tx, pk(id))
		if err != nil {
			return err
		}
		if d == nil || d.Schedule != pb.State_STATE_AWAITING_RELAY || d.ReleasedAt < max(d.Admitted, d.NotBefore) || d.TTL != msg.ExpiresAt || d.NotBefore != msg.NotBefore ||
			d.Expired[s.Group] || d.Topic != r.topic || d.MessageID != msg.Id ||
			!slices.Contains(d.Groups, s.Group) || !bytes.Equal(d.Digest, hash(body)) {
			return errInvariant
		}
		var life *lifecycle
		if s.Topic == r.topic {
			// The normal row must be new. tx.put below guards its absence
			// in the same Apply as the binding.
			if f.Key != pk(id) || envelope.Cycle != 0 || envelope.Subscription != "" || envelope.Origin != nil {
				return errInvariant
			}
			origin := &pb.Origin{EventId: f.ID, Partition: s.Partition, Offset: f.Offset, PublishedAt: f.Published, AppendedAt: f.Appended}
			if d.Origin == nil {
				d.Origin = origin
				tx.put(pk(id), d)
				tx.put(eventKey(f.ID), id)
			} else if !proto.Equal(d.Origin, origin) {
				return errInvariant
			}
			life = &lifecycle{ID: id, Group: s.Group, Origin: origin, Clock: d.ReleasedAt, TTL: d.TTL, State: ready, Lane: normal}
			tx.write(bodyKey(id, s.Group), body)
		} else {
			life, err = read[lifecycle](tx, rowKey(id, s.Group))
			if err != nil {
				return err
			}
			if life == nil || life.TTL != d.TTL || life.State != queued || f.Key != rowKey(id, s.Group) || envelope.Subscription != s.Group ||
				envelope.Cycle != life.Cycle || !proto.Equal(life.Origin, envelope.Origin) || bytes.Equal(f.ID, life.Transport) || bytes.Equal(f.ID, life.Origin.EventId) {
				return errInvariant
			}
			life.Lane = redrive
			life.State = ready
		}
		c.ID, c.Transport = id, f.ID
		life.Transport = f.ID
		life.Partition = s.Partition
		life.Offset = f.Offset
		life.Clock = max(life.Clock, b.now())
		if life.Lane == redrive {
			life.append(tx, life.record(r))
		}
		if life.TTL != 0 {
			tx.put(dueKey("ttl", life.TTL, ref(id, s.Group)), workRef{id, s.Group})
		}
		tx.put(laneKey(s), c)
		tx.put(rowKey(id, s.Group), life)
		bound = true
		return nil
	})
	if err == nil && bound && r.push == nil {
		// One head permits one reservation. Wake one local waiter without
		// competing for the worker's separate settlement notification.
		select {
		case b.pullReady[s] <- struct{}{}:
		default:
		}
	}
	return settled, err
}
