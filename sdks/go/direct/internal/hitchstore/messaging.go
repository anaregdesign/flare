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
		return storage.Progress{}, assignmentError(err)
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
