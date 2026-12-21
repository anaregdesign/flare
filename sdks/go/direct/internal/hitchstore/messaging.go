package hitchstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

const (
	maxPayloadBytes   = 320 << 10
	maxPublicationKey = 256
	// MinimumRetentionBytes covers one full envelope including its ordering
	// key, Topic, Hitch metadata and admission margin.
	MinimumRetentionBytes = maxPayloadBytes + 512
)

func (s *Store) subscription(scope storage.Scope, owner string) sdk.Subscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	return sdk.Subscription{
		TopicID: scope.Topic, Partition: scope.Partition, Group: scope.Group, Consumer: owner,
		ClusterIncarnation: s.incarnation, MaxInFlight: 1,
	}
}

func protectedBootstrap(info *sdk.ClusterInspectResponse) bool {
	p := info.GetPolicy()
	return info.GetExists() && p.GetProtected() && len(p.Principals) > 0 &&
		info.Generation == 0 && info.Revision == 0 && info.Assignment == nil &&
		len(p.KeyPrefix) == 0 && p.Kind == sdk.ClusterEventKind_EVENT_KIND_UNSPECIFIED &&
		p.MaxNacks == 0 && p.ReplayMillis == 0 && p.ReplayBytes == 0
}

// Inspect checks the cluster-wide bootstrap policy, rejects mutable Group
// policies and pins this process to one cluster incarnation.
func (s *Store) Inspect(ctx context.Context, scope storage.Scope) (storage.Progress, error) {
	info, err := s.space.Inspect(ctx, s.subscription(scope, ""))
	if err != nil {
		return storage.Progress{}, storageError(err)
	}
	if !protectedBootstrap(info) {
		return storage.Progress{}, fmt.Errorf("expected protected bootstrap Group %q on Topic %q partition %d", scope.Group, scope.Topic, scope.Partition)
	}
	if !bytes.Equal(info.PolicyDigest, s.policyDigest[:]) {
		return storage.Progress{}, errors.New("Hitch bootstrap policy digest does not match WHISTLE_HITCH_POLICY_FILE")
	}
	if info.CapacityBytes < MinimumRetentionBytes {
		return storage.Progress{}, fmt.Errorf("Topic %q requires at least %d retained bytes per partition", scope.Topic, MinimumRetentionBytes)
	}
	if scope.Partition >= info.Partitions || info.Partitions > 256 || len(info.Incarnation) == 0 ||
		info.OldestOffset > info.NextOffset || info.NextOffset > info.EndOffset || info.OldestAgeMillis < 0 ||
		info.OffsetExpired || info.OutstandingRanges > 1 || info.CompletedRanges != 0 {
		return storage.Progress{}, errors.New("invalid Hitch Group state")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.incarnation == nil {
		s.incarnation = bytes.Clone(info.Incarnation)
	} else if !bytes.Equal(s.incarnation, info.Incarnation) {
		return storage.Progress{}, errors.New("Hitch cluster incarnation changed")
	}
	return storage.Progress{
		Owner: info.Owner, Epoch: info.Epoch, Partitions: info.Partitions, Next: info.NextOffset, End: info.EndOffset, OldestAgeMillis: info.OldestAgeMillis,
		Principals: slices.Clone(info.Policy.Principals), Incarnation: bytes.Clone(info.Incarnation),
	}, nil
}

// Receive resumes at the durable Group head. Closing the stream releases only
// the transport. The Assignment survives until expiry or explicit release,
// independently of any application lease persisted by Whistle.
func (s *Store) Receive(ctx context.Context, scope storage.Scope, owner string, observe func(uint64)) (storage.Frame, error) {
	sub := s.subscription(scope, owner)
	if len(sub.ClusterIncarnation) == 0 {
		return storage.Frame{}, errors.New("Hitch inspection required before delivery")
	}
	// Fence even a delayed initial RPC. A concurrent release changes the
	// epoch and the next bounded attempt takes a fresh observation.
	p, err := s.Inspect(ctx, scope)
	if err != nil {
		return storage.Frame{}, err
	}
	sub.ExpectedAssignmentEpoch = &p.Epoch
	sub.WaitForAssignment = true
	stream, err := s.space.Subscribe(ctx, sub, nil, 1, MinimumRetentionBytes)
	if err != nil {
		return storage.Frame{}, transportError(err)
	}
	defer stream.Close()
	return receive(scope.Topic, observe, stream.Receive)
}

func transportError(err error) error {
	if connect.CodeOf(err) == connect.CodeAborted {
		return storage.ErrAssignmentChanged
	}
	return storageError(err)
}

func receive(topic string, observe func(uint64), next func() (*sdk.Delivery, error)) (storage.Frame, error) {
	for {
		d, err := next()
		if err != nil {
			return storage.Frame{}, transportError(err)
		}
		if d == nil {
			return storage.Frame{}, errors.New("missing Hitch delivery")
		}
		if len(d.Events) == 0 && len(d.AckToken) == 0 {
			if observe != nil {
				observe(d.AssignmentEpoch)
			}
			continue // readiness or heartbeat
		}
		if len(d.Events) != 1 || len(d.AckToken) != 32 {
			return storage.Frame{}, errors.New("invalid Hitch delivery range")
		}
		e := d.Events[0]
		p := e.GetPublication()
		if len(e.GetEventId()) != 32 || e.Change != nil || e.Offset != d.NextOffset || e.Offset >= d.EndOffset ||
			e.SourceUnixMillis > math.MaxInt64 || e.AcceptedUnixMillis <= 0 || p.GetTopicId() != topic ||
			len(p.GetKey()) == 0 || len(p.Key) > maxPublicationKey || len(p.Payload) == 0 || len(p.Payload) > maxPayloadBytes {
			return storage.Frame{}, errors.New("invalid Hitch publication")
		}
		if observe != nil {
			observe(d.AssignmentEpoch)
		}
		return storage.Frame{
			ID: e.EventId, Payload: p.Payload, Token: d.AckToken, Key: string(p.Key),
			Offset: e.Offset, Published: int64(e.SourceUnixMillis), Appended: e.AcceptedUnixMillis,
		}, nil
	}
}

// Release is conditional at Hitch commit. Never ACK pending work, even
// if the client cannot determine the outcome of this request.
func (s *Store) Release(ctx context.Context, scope storage.Scope, owner string, epoch uint64) error {
	sub := s.subscription(scope, owner)
	if len(sub.ClusterIncarnation) == 0 || owner == "" || epoch == 0 {
		return errors.New("missing Assignment identity")
	}
	return storageError(s.space.ReleaseAssignment(ctx, sub, epoch))
}

// Ack performs physical cleanup. Call only after confirming a settled prefix
// beyond this head. The caller must inspect progress after an uncertain reply.
func (s *Store) Ack(ctx context.Context, scope storage.Scope, owner string, token []byte) error {
	sub := s.subscription(scope, owner)
	if len(sub.ClusterIncarnation) == 0 {
		return errors.New("Hitch inspection required before ACK")
	}
	_, err := s.space.Ack(ctx, sub, token)
	return transportError(err)
}
