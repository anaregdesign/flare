package hitchstore

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

func request(change storage.Change) (*sdk.ApplyRequest, error) {
	if len(change.Expected)+len(change.Writes) > maxOperations {
		return nil, storage.ErrFull
	}
	if len(change.Expected) == 0 {
		return nil, errors.New("missing transaction guards")
	}
	req := &sdk.ApplyRequest{}
	for _, k := range slices.Sorted(maps.Keys(change.Expected)) {
		revision := change.Expected[k]
		if len(k) == 0 || len(k) > maxKeyBytes || revision != nil && len(revision) == 0 {
			return nil, errors.New("invalid transaction guard")
		}
		check := sdk.CheckAbsent([]byte(k))
		if revision != nil {
			check = sdk.CheckRevision([]byte(k), revision)
		}
		req.Checks = append(req.Checks, check)
	}
	for _, k := range slices.Sorted(maps.Keys(change.Writes)) {
		if _, ok := change.Expected[k]; !ok {
			return nil, errors.New("write without a transaction guard")
		}
		value := change.Writes[k]
		if len(value) > maxValueBytes {
			return nil, storage.ErrFull
		}
		if value == nil {
			req.Mutations = append(req.Mutations, sdk.DeleteMutation([]byte(k)))
		} else {
			req.Mutations = append(req.Mutations, sdk.PutMutation([]byte(k), value))
		}
	}
	if p := change.Publish; p != nil {
		if !sdk.ValidKeyspace(p.Topic) || change.Writes[p.Key] == nil || len(p.Key) > maxPublicationKey || len(p.Payload) == 0 {
			return nil, errors.New("invalid or unbound Whistle publication")
		}
		if len(p.Payload) > maxPayloadBytes {
			return nil, storage.ErrFull
		}
		req.Publications = []*sdk.Publication{{TopicId: p.Topic, Key: []byte(p.Key), Payload: p.Payload}}
	}
	return req, nil
}

func decision(res *sdk.ApplyResponse, checks int) error {
	if res.GetApplied() != nil {
		return nil
	}
	if failed := res.GetConditionFailed(); failed != nil && uint64(failed.CheckIndex) < uint64(checks) {
		return storage.ErrConflict
	}
	return storage.ErrUnknown
}

// Apply prepares a single immutable request, including a Hitch operation ID
// and (for a distributed transaction) its start timestamp. The SDK validates
// the final 4 MiB encoded request budget during preparation. A lost reply is
// resolved only with that exact request. An absent or expired receipt leaves
// the decision unknown for the caller to reconcile against Whistle state.
func (s *Store) Apply(ctx context.Context, change storage.Change) error {
	req, err := request(change)
	if err != nil {
		return err
	}
	for _, pub := range req.Publications {
		def := s.bindings[pub.TopicId]
		if def == nil {
			return errors.New("unbound Hitch publication")
		}
		pub.RoutingRevision = def.Revision
	}
	prepared, err := s.space.PrepareApply(ctx, req)
	if err != nil {
		return storageError(err)
	}
	if len(prepared.GetOperationId()) == 0 {
		return errors.New("missing Hitch operation ID")
	}
	res, err := s.space.Apply(ctx, prepared)
	if err == nil {
		if result := decision(res, len(req.Checks)); result != storage.ErrUnknown {
			return result
		}
	} else if !uncertain(err) {
		return storageError(err)
	}
	observed, err := s.space.LookupApply(ctx, prepared)
	if err != nil {
		if errors.Is(err, sdk.ErrTransactionConflict) {
			return storage.ErrConflict
		}
		return storage.ErrUnknown
	}
	return decision(observed, len(req.Checks))
}

func uncertain(err error) bool {
	return errors.Is(err, sdk.ErrUnknownCommit) || errors.Is(err, sdk.ErrOperationExpired) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}
