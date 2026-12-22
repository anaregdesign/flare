package hitchstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	var rev uint64
	if def := s.bindings[scope.Topic]; def != nil {
		rev = def.Revision
	}
	return sdk.Subscription{Generation: s.generation[scope], RoutingRevision: rev,
		TopicID: scope.Topic, Partition: scope.Partition, Group: scope.Group, Consumer: owner,
		ClusterIncarnation: s.incarnation, MaxInFlight: 1,
	}
}

func protectedBootstrap(info *sdk.ClusterInspectResponse) bool {
	p := info.GetPolicy()
	return info.GetExists() && p.GetProtected() && len(p.Principals) > 0 &&
		((info.Generation == 0 && info.Revision == 0 && info.Assignment == nil) || (info.Generation > 0 && info.Revision > 0 && info.Assignment != nil && info.Assignment.Revision > 0)) &&
		len(p.KeyPrefix) == 0 && p.Kind == sdk.ClusterEventKind_EVENT_KIND_UNSPECIFIED &&
		p.MaxNacks == 0 && p.ReplayMillis == 0 && p.ReplayBytes == 0
}

// Inspect verifies the pinned definition and protected Group policy.
func (s *Store) Inspect(ctx context.Context, scope storage.Scope) (storage.Progress, error) {
	info, err := s.space.Inspect(ctx, s.subscription(scope, ""))
	if err != nil {
		return storage.Progress{}, assignmentError(err)
	}
	return s.progress(scope, info)
}
func (s *Store) progress(scope storage.Scope, info *sdk.ClusterInspectResponse) (storage.Progress, error) {
	if info == nil || !protectedBootstrap(info) {
		return storage.Progress{}, fmt.Errorf("expected protected bootstrap Group %q on Topic %q partition %d", scope.Group, scope.Topic, scope.Partition)
	}
	def := s.bindings[scope.Topic]
	if def == nil || !bytes.Equal(info.PolicyDigest, def.Digest) || info.RoutingRevision != def.Revision || info.Partitions != def.Partitions || !bytes.Equal(info.Incarnation, def.Incarnation) || !slices.Equal(info.Policy.Principals, def.Groups[scope.Group]) {
		return storage.Progress{}, errors.New("Hitch Topic or Group binding changed")
	}
	if info.CapacityBytes < MinimumRetentionBytes {
		return storage.Progress{}, fmt.Errorf("Topic %q requires at least %d retained bytes per partition", scope.Topic, MinimumRetentionBytes)
	}
	if scope.Partition >= info.Partitions || len(info.Incarnation) == 0 ||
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
	if s.generation == nil {
		s.generation = map[storage.Scope]uint64{}
	}
	s.generation[scope] = max(s.generation[scope], info.Generation)
	return storage.Progress{
		LeaseActive: info.LeaseActive, Managed: info.Assignment != nil, Assigned: info.Assignment.GetConsumer(), Generation: info.Generation, RoutingRevision: info.RoutingRevision,
		Owner: info.Owner, Epoch: info.Epoch, Partitions: info.Partitions, Next: info.NextOffset, End: info.EndOffset, OldestAgeMillis: info.OldestAgeMillis,
		Principals: slices.Clone(info.Policy.Principals), Incarnation: bytes.Clone(info.Incarnation),
	}, nil
}

func assignmentError(err error) error {
	switch connect.CodeOf(err) {
	case connect.CodeUnavailable:
		return errors.Join(storage.ErrUnavailable, err)
	case connect.CodeAborted:
		return errors.Join(storage.ErrAssignmentChanged, err)
	default:
		return storageError(err)
	}
}

func transportError(err error) error {
	if connect.CodeOf(err) == connect.CodeAborted {
		return storage.ErrAssignmentChanged
	}
	return storageError(err)
}

// Release is conditional at Hitch commit. Never ACK pending work, even
// if the client cannot determine the outcome of this request.
func (s *Store) Release(ctx context.Context, scope storage.Scope, owner string, epoch uint64) error {
	sub := s.subscription(scope, owner)
	if len(sub.ClusterIncarnation) == 0 || owner == "" || epoch == 0 {
		return errors.New("missing Assignment identity")
	}
	return assignmentError(s.space.ReleaseAssignment(ctx, sub, epoch))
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
