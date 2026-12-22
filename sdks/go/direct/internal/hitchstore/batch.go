package hitchstore

import (
	"context"
	"errors"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

type watch struct{ *sdk.AssignmentWatch }

func (w watch) Receive() ([]int, error) {
	snap, err := w.AssignmentWatch.Receive()
	if err != nil {
		return nil, receiverError(err)
	}
	return snap.Assigned, nil
}

func Controls(client *sdk.Client, consumer string, stores map[string]*Store) *storage.Controls {
	positions := func(members []storage.Member, release bool) []sdk.AssignmentPosition {
		out := make([]sdk.AssignmentPosition, len(members))
		for i, m := range members {
			sub := sdk.Subscription{TopicID: m.Scope.Topic, Partition: m.Scope.Partition, Group: m.Scope.Group, Consumer: m.Owner, ClusterIncarnation: m.Incarnation, RoutingRevision: m.RoutingRevision}
			if release {
				sub.Generation = m.Generation
				sub.ExpectedAssignmentEpoch = &m.Epoch
			}
			out[i] = sdk.AssignmentPosition{Keyspace: m.Keyspace, Subscription: sub}
		}
		return out
	}
	return &storage.Controls{
		Consumer: consumer,
		Watch: func(ctx context.Context, m []storage.Member) (storage.Watch, error) {
			w, err := client.WatchAssignments(ctx, positions(m, false))
			if err != nil {
				return nil, receiverError(err)
			}
			return watch{w}, nil
		},
		Inspect: func(ctx context.Context, m []storage.Member) ([]storage.Progress, error) {
			records, err := client.InspectMany(ctx, positions(m, false))
			if err != nil {
				return nil, assignmentError(err)
			}
			if len(records) != len(m) {
				return nil, errors.New("incomplete Hitch inspection")
			}
			out := make([]storage.Progress, len(m))
			for i, v := range records {
				if v.Err != nil {
					return nil, assignmentError(v.Err)
				}
				store := stores[m[i].Keyspace]
				if !v.Confirmed || store == nil {
					return nil, storage.ErrUnavailable
				}
				out[i], err = store.progress(m[i].Scope, v.State)
				if err != nil {
					return nil, err
				}
			}
			return out, nil
		},
		Release: func(ctx context.Context, m []storage.Member) []error {
			records, err := client.ReleaseAssignments(ctx, positions(m, true))
			out := make([]error, len(m))
			for i := range m {
				switch {
				case i < len(records) && records[i].Err != nil:
					out[i] = assignmentError(records[i].Err)
				case i < len(records) && records[i].Confirmed:
				case err != nil:
					out[i] = assignmentError(err)
				default:
					out[i] = storage.ErrUnavailable
				}
			}
			return out
		},
	}
}
