package hitchstore

import (
	"context"
	"errors"
	"math"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

func receiverError(err error) error {
	if errors.Is(err, sdk.ErrInvalidArgument) || connect.CodeOf(err) == connect.CodeInvalidArgument {
		return storage.ErrInvalidReceiver
	}
	return transportError(err)
}

func receiverLimits() sdk.SubscriptionLimits {
	return sdk.SubscriptionLimits{MaxEvents: 8, MaxInFlight: 8, MaxBytes: 4 << 20}
}

func subscriptionMember(m storage.Member) sdk.SubscriptionMember {
	return sdk.SubscriptionMember{Keyspace: m.Keyspace, MaxEvents: 1, MaxBytes: MinimumRetentionBytes,
		Subscription: sdk.Subscription{TopicID: m.Scope.Topic, Partition: m.Scope.Partition, Group: m.Scope.Group, Consumer: m.Owner, Generation: m.Generation, RoutingRevision: m.RoutingRevision,
			ClusterIncarnation: m.Incarnation, MaxInFlight: 1, WaitForAssignment: true, ExpectedAssignmentEpoch: &m.Epoch}}
}

// SubscribeMany borrows the Direct client. The SDK owns physical routing,
// reconnection and credit. Indexes refer to this immutable member list.
func SubscribeMany(client *sdk.Client) storage.OpenReceiver {
	return func(ctx context.Context, members []storage.Member) (storage.Receiver, error) {
		subs := make([]sdk.SubscriptionMember, len(members))
		for i, m := range members {
			subs[i] = subscriptionMember(m)
		}
		set, err := client.SubscribeMany(ctx, subs, receiverLimits())
		if err != nil {
			return nil, receiverError(err)
		}
		return &subscriptionSet{SubscriptionSet: set, members: members}, nil
	}
}

type subscriptionSet struct {
	*sdk.SubscriptionSet
	members []storage.Member
}

func (s *subscriptionSet) Receive() (*storage.Delivery, error) {
	got, err := s.SubscriptionSet.Receive()
	if err != nil {
		return nil, receiverError(err)
	}
	if got == nil {
		return nil, errors.New("missing Hitch member delivery")
	}
	if got.Err != nil {
		return &storage.Delivery{Index: got.Index, Err: transportError(got.Err)}, nil
	}
	if got.Index < 0 || got.Index >= len(s.members) {
		got.Release()
		return &storage.Delivery{Index: got.Index, Err: errors.New("unexpected Hitch member")}, nil
	}
	f, err := decodeFrame(s.members[got.Index].Scope.Topic, got.Delivery)
	if err != nil {
		got.Release()
		return &storage.Delivery{Index: got.Index, Err: err}, nil
	}
	return &storage.Delivery{Index: got.Index, Epoch: got.Delivery.AssignmentEpoch, Frame: f, Release: got.Release, Park: got.Park}, nil
}

func decodeFrame(topic string, d *sdk.Delivery) (*storage.Frame, error) {
	if d == nil {
		return nil, errors.New("missing Hitch delivery")
	}
	if len(d.Events) == 0 && len(d.AckToken) == 0 {
		return nil, nil
	}
	if len(d.Events) != 1 || len(d.AckToken) != 32 {
		return nil, errors.New("invalid Hitch delivery range")
	}
	e := d.Events[0]
	p := e.GetPublication()
	if len(e.GetEventId()) != 32 || e.Change != nil || e.Offset != d.NextOffset || e.Offset >= d.EndOffset ||
		e.SourceUnixMillis > math.MaxInt64 || e.AcceptedUnixMillis <= 0 || p.GetTopicId() != topic ||
		len(p.GetKey()) == 0 || len(p.Key) > maxPublicationKey || len(p.Payload) == 0 || len(p.Payload) > maxPayloadBytes {
		return nil, errors.New("invalid Hitch publication")
	}
	return &storage.Frame{ID: e.EventId, Payload: p.Payload, Token: d.AckToken, Key: string(p.Key), Offset: e.Offset, Published: int64(e.SourceUnixMillis), Appended: e.AcceptedUnixMillis}, nil
}
