package broker

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strings"

	pb "github.com/anaregdesign/flare/pb/flare/v1"
	"github.com/anaregdesign/flare/server/internal/storage"
	"github.com/anaregdesign/hitch/sdk"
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
}

var wire = proto.MarshalOptions{Deterministic: true}

func validMessage(m *pb.Message) bool {
	return sdk.ValidKeyspace(m.GetTopic()) && sdk.ValidKeyspace(m.GetId()) && len(m.Data) > 0 && len(m.Data) <= 256<<10 && proto.Size(m)-len(m.Data) <= 16<<10 && len(m.ProtoReflect().GetUnknown()) == 0
}
func enqueue(tx *transaction, topic, key string, envelope *pb.Delivery) error {
	data, err := wire.Marshal(envelope)
	if err != nil || len(data) > 320<<10 {
		return ErrInvalid
	}
	tx.change.Publish = &storage.Publication{Topic: topic, Key: key, Payload: data}
	return nil
}

func (b *Broker) Publish(ctx context.Context, token string, req *pb.PublishRequest) (*pb.PublishResponse, error) {
	m := req.GetMessage()
	grant := b.auth(token)
	if _, enabled := b.ticks[grant.publisher]; enabled && grant.publisher == m.GetTopic() && strings.HasPrefix(m.GetId(), tickPrefix) {
		return nil, ErrInvalid
	}
	return b.publish(ctx, grant, m)
}

func (b *Broker) publish(ctx context.Context, grant access, m *pb.Message) (*pb.PublishResponse, error) {
	if !validMessage(m) {
		return nil, ErrInvalid
	}
	if grant.publisher != m.Topic {
		return nil, ErrDenied
	}
	payload, err := wire.Marshal(m)
	if err != nil {
		return nil, ErrInvalid
	}
	digest := hash(payload)
	key := composite(m.Topic, m.Id)
	n := hash(key)[0]
	bucketKey := "bucket/" + serial(uint64(n))
	slotKey := "dedup/" + component(m.Topic) + "/" + component(m.Id)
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
		clock.Clock = max(clock.Clock, b.now())
		prior, err := read[slot](tx, slotKey)
		if err != nil {
			return err
		}
		duplicate := prior != nil && prior.Expires > clock.Clock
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
			tx.put(pk(id), descriptor{Topic: m.Topic, MessageID: m.Id, Admitted: clock.Clock, Expires: end, Digest: digest, Groups: b.topics[m.Topic], Expired: map[string]bool{}})
			if err = enqueue(tx, m.Topic, pk(id), &pb.Delivery{Message: m, PublicationId: id}); err != nil {
				return err
			}
		}
		tx.put(bucketKey, clock)
		result = &pb.PublishResponse{Topic: m.Topic, Id: m.Id, PublicationId: prior.ID, AdmittedAt: prior.Admitted, DedupExpiresAt: prior.Expires, Duplicate: duplicate}
		return nil
	})
	if err != nil {
		return nil, err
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
		if d == nil || d.Expired[s.Group] || d.Topic != r.topic || d.MessageID != msg.Id || !slices.Contains(d.Groups, s.Group) || !bytes.Equal(d.Digest, hash(body)) {
			return errInvariant
		}
		life, err := read[lifecycle](tx, rowKey(id, s.Group))
		if err != nil {
			return err
		}
		if s.Topic == r.topic {
			if f.Key != pk(id) || life != nil || envelope.Cycle != 0 || envelope.Subscription != "" || envelope.Origin != nil {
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
			life = &lifecycle{ID: id, Group: s.Group, Origin: origin, Clock: d.Admitted, State: ready, Lane: normal}
			tx.write(bodyKey(id, s.Group), body)
		} else {
			if life == nil || life.State != queued || f.Key != rowKey(id, s.Group) || envelope.Subscription != s.Group ||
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
