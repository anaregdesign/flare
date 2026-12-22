package hitchstore

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

type writeSpace struct {
	*sdk.Keyspace
	prepares, applies, lookups      int
	prepared, applied, lookedUp     *sdk.ApplyRequest
	applyResult, lookupResult       *sdk.ApplyResponse
	prepareErr, applyErr, lookupErr error
}

func (s *writeSpace) PrepareApply(_ context.Context, req *sdk.ApplyRequest) (*sdk.ApplyRequest, error) {
	s.prepares++
	s.prepared = proto.CloneOf(req)
	s.prepared.Keyspace = "whistle"
	s.prepared.OperationId = []byte("operation")
	return s.prepared, s.prepareErr
}

func (s *writeSpace) Apply(_ context.Context, req *sdk.ApplyRequest) (*sdk.ApplyResponse, error) {
	s.applies++
	s.applied = req
	return s.applyResult, s.applyErr
}

func (s *writeSpace) LookupApply(_ context.Context, req *sdk.ApplyRequest) (*sdk.ApplyResponse, error) {
	s.lookups++
	s.lookedUp = req
	return s.lookupResult, s.lookupErr
}

func guarded() storage.Change {
	return storage.Change{
		Expected: map[string][]byte{"old": []byte("revision"), "new": nil, "check": []byte("read")},
		Writes:   map[string][]byte{"old": nil, "new": []byte("descriptor")},
		Publish:  &storage.Publication{Topic: "jobs", Key: "new", Payload: []byte("payload")},
	}
}

func TestApplySingleGuardedDecision(t *testing.T) {
	space := &writeSpace{applyResult: &sdk.ApplyResponse{Result: &sdk.ApplyResponse_Applied{Applied: &sdk.Applied{}}}}
	store := Store{space: space, bindings: map[string]*sdk.TopicMetadata{"jobs": {Revision: 3}}}
	if err := store.Apply(t.Context(), guarded()); err != nil {
		t.Fatal(err)
	}
	want := &sdk.ApplyRequest{
		Keyspace: "whistle", OperationId: []byte("operation"),
		Checks: []*sdk.Check{
			sdk.CheckRevision([]byte("check"), []byte("read")),
			sdk.CheckAbsent([]byte("new")),
			sdk.CheckRevision([]byte("old"), []byte("revision")),
		},
		Mutations:    []*sdk.Mutation{sdk.PutMutation([]byte("new"), []byte("descriptor")), sdk.DeleteMutation([]byte("old"))},
		Publications: []*sdk.Publication{{TopicId: "jobs", RoutingRevision: 3, Key: []byte("new"), Payload: []byte("payload")}},
	}
	if space.prepares != 1 || space.applies != 1 || space.lookups != 0 || !proto.Equal(space.applied, want) {
		t.Fatalf("expected one prepared Apply, got %+v", space)
	}
}

func TestApplyReconcilesExactOperation(t *testing.T) {
	applied := &sdk.ApplyResponse{Result: &sdk.ApplyResponse_Applied{Applied: &sdk.Applied{}}}
	rejected := &sdk.ApplyResponse{Result: &sdk.ApplyResponse_ConditionFailed{ConditionFailed: &sdk.ConditionFailed{CheckIndex: 1}}}
	bad := &sdk.ApplyResponse{Result: &sdk.ApplyResponse_ConditionFailed{ConditionFailed: &sdk.ConditionFailed{CheckIndex: 7}}}
	full := errors.Join(errors.New("no capacity"), sdk.ErrResourceExhausted)
	for _, tc := range []struct {
		name      string
		result    *sdk.ApplyResponse
		err       error
		lookup    *sdk.ApplyResponse
		lookupErr error
		lookups   int
		want      error
	}{
		{"failed check", rejected, nil, nil, nil, 0, storage.ErrConflict},
		{"conflict", nil, sdk.ErrTransactionConflict, nil, nil, 0, storage.ErrConflict},
		{"full", nil, full, nil, nil, 0, storage.ErrFull},
		{"lost reply committed", nil, sdk.ErrUnknownCommit, applied, nil, 1, nil},
		{"lost reply failed check", nil, sdk.ErrUnknownCommit, rejected, nil, 1, storage.ErrConflict},
		{"lost reply rollback", nil, sdk.ErrUnknownCommit, nil, sdk.ErrTransactionConflict, 1, storage.ErrConflict},
		{"lost reply expired", nil, sdk.ErrUnknownCommit, nil, sdk.ErrOperationExpired, 1, storage.ErrUnknown},
		{"no lookup evidence", nil, sdk.ErrUnknownCommit, nil, nil, 1, storage.ErrUnknown},
		{"timeout", nil, context.DeadlineExceeded, nil, context.DeadlineExceeded, 1, storage.ErrUnknown},
		{"canceled", nil, context.Canceled, nil, context.Canceled, 1, storage.ErrUnknown},
		{"expired", nil, sdk.ErrOperationExpired, nil, sdk.ErrOperationExpired, 1, storage.ErrUnknown},
		{"lookup at capacity", nil, sdk.ErrUnknownCommit, nil, full, 1, storage.ErrUnknown},
		{"malformed reply", bad, nil, applied, nil, 1, nil},
		{"malformed lookup", nil, nil, bad, nil, 1, storage.ErrUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			space := &writeSpace{applyResult: tc.result, applyErr: tc.err, lookupResult: tc.lookup, lookupErr: tc.lookupErr}
			store := Store{space: space, bindings: map[string]*sdk.TopicMetadata{"jobs": {Revision: 3}}}
			err := store.Apply(t.Context(), guarded())
			if !errors.Is(err, tc.want) || space.prepares != 1 || space.applies != 1 || space.lookups != tc.lookups ||
				space.applied != space.prepared || tc.lookups != 0 && space.lookedUp != space.prepared {
				t.Fatalf("Apply = %v, calls %+v", err, space)
			}
		})
	}
}

func TestRejectInvalidTransactionsBeforeDispatch(t *testing.T) {
	for name, change := range map[string]func(*storage.Change){
		"unguarded":             func(c *storage.Change) { delete(c.Expected, "old") },
		"empty revision":        func(c *storage.Change) { c.Expected["old"] = []byte{} },
		"wrong publication key": func(c *storage.Change) { c.Publish.Key = "check" },
		"publication on delete": func(c *storage.Change) { c.Publish.Key = "old" },
		"empty payload":         func(c *storage.Change) { c.Publish.Payload = nil },
		"oversized envelope":    func(c *storage.Change) { c.Publish.Payload = make([]byte, maxPayloadBytes+1) },
		"oversized value":       func(c *storage.Change) { c.Writes["new"] = make([]byte, maxValueBytes+1) },
		"operation limit": func(c *storage.Change) {
			for i := range maxOperations {
				c.Expected[strconv.Itoa(i)] = nil
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			space := &writeSpace{}
			store := Store{space: space, bindings: map[string]*sdk.TopicMetadata{"jobs": {Revision: 3}}}
			c := guarded()
			change(&c)
			if err := store.Apply(t.Context(), c); err == nil || space.prepares != 0 || space.applies != 0 {
				t.Fatalf("invalid Apply = %v, calls %+v", err, space)
			}
		})
	}
	space := &writeSpace{prepareErr: sdk.ErrResourceExhausted}
	store := Store{space: space, bindings: map[string]*sdk.TopicMetadata{"jobs": {Revision: 3}}}
	if err := store.Apply(t.Context(), guarded()); !errors.Is(err, storage.ErrFull) || space.applies != 0 {
		t.Fatalf("invalid PrepareApply = %v, calls %+v", err, space)
	}
}
