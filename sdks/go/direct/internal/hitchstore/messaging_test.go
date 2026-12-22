package hitchstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

type messageSpace struct {
	*sdk.Keyspace
	info  *sdk.ClusterInspectResponse
	sub   sdk.Subscription
	token []byte
	epoch uint64
	err   error
}

func (s *messageSpace) Inspect(_ context.Context, sub sdk.Subscription) (*sdk.ClusterInspectResponse, error) {
	s.sub = sub
	return s.info, s.err
}

func (s *messageSpace) ReleaseAssignment(_ context.Context, sub sdk.Subscription, epoch uint64) error {
	s.sub, s.epoch = sub, epoch
	return s.err
}

func (s *messageSpace) Ack(_ context.Context, sub sdk.Subscription, token []byte) (uint64, error) {
	s.sub, s.token = sub, token
	return 0, s.err
}

var testPolicyDigest = sha256.Sum256([]byte("test policy"))

func group() *sdk.ClusterInspectResponse {
	return &sdk.ClusterInspectResponse{
		Exists:       true,
		Policy:       &sdk.ClusterSubscriptionPolicy{Protected: true, Principals: []string{"whistle"}},
		PolicyDigest: bytes.Clone(testPolicyDigest[:]),
		Partitions:   2, CapacityBytes: 1 << 20, Incarnation: []byte("cluster"),
		NextOffset: 2, EndOffset: 5, OutstandingRanges: 1, OldestAgeMillis: 650,
	}
}

func TestInspectProtectedGroupPinsIncarnation(t *testing.T) {
	space := &messageSpace{info: group()}
	store := Store{space: space, bindings: map[string]*sdk.TopicMetadata{"jobs": {Digest: testPolicyDigest[:], Partitions: 2, Incarnation: []byte("cluster"), Groups: map[string][]string{"mail": {"whistle"}}}}}
	scope := storage.Scope{Topic: "jobs", Group: "mail", Partition: 1}
	want := storage.Progress{Partitions: 2, Next: 2, End: 5, OldestAgeMillis: 650, Principals: []string{"whistle"}, Incarnation: []byte("cluster")}
	got, err := store.Inspect(t.Context(), scope)
	if err != nil || !reflect.DeepEqual(got, want) || space.sub.TopicID != scope.Topic || space.sub.Group != scope.Group || space.sub.Partition != 1 {
		t.Fatalf("Inspect = %v, %v, target %v", got, err, space.sub)
	}
	got.Incarnation[0] = 'x'
	space.info.Incarnation = []byte("restored")
	if _, err = store.Inspect(t.Context(), scope); err == nil || string(space.sub.ClusterIncarnation) != "cluster" {
		t.Fatal("accepted an incarnation change")
	}
}

func TestInspectRejectsUnsupportedPolicyAndProgress(t *testing.T) {
	for name, change := range map[string]func(*sdk.ClusterInspectResponse){
		"absent":              func(i *sdk.ClusterInspectResponse) { i.Exists = false },
		"unprotected":         func(i *sdk.ClusterInspectResponse) { i.Policy.Protected = false },
		"filtered":            func(i *sdk.ClusterInspectResponse) { i.Policy.KeyPrefix = []byte("skip") },
		"event selection":     func(i *sdk.ClusterInspectResponse) { i.Policy.Kind = sdk.ClusterEventKind_EVENT_KIND_PUBLICATION },
		"quarantine":          func(i *sdk.ClusterInspectResponse) { i.Policy.MaxNacks = 3 },
		"changed":             func(i *sdk.ClusterInspectResponse) { i.Generation = 1 },
		"managed":             func(i *sdk.ClusterInspectResponse) { i.Assignment = &sdk.ClusterAssignment{} },
		"undersized":          func(i *sdk.ClusterInspectResponse) { i.CapacityBytes = MinimumRetentionBytes - 1 },
		"expired":             func(i *sdk.ClusterInspectResponse) { i.OffsetExpired = true },
		"wrong partition":     func(i *sdk.ClusterInspectResponse) { i.Partitions = 1 },
		"cursor past tail":    func(i *sdk.ClusterInspectResponse) { i.NextOffset = 6 },
		"multi-range":         func(i *sdk.ClusterInspectResponse) { i.OutstandingRanges = 2 },
		"missing incarnation": func(i *sdk.ClusterInspectResponse) { i.Incarnation = nil },
		"missing digest":      func(i *sdk.ClusterInspectResponse) { i.PolicyDigest = nil },
		"different manifest":  func(i *sdk.ClusterInspectResponse) { i.PolicyDigest[0] ^= 1 },
	} {
		t.Run(name, func(t *testing.T) {
			space := &messageSpace{info: group()}
			change(space.info)
			store := Store{space: space, bindings: map[string]*sdk.TopicMetadata{"jobs": {Digest: testPolicyDigest[:], Partitions: 2, Incarnation: []byte("cluster"), Groups: map[string][]string{"mail": {"whistle"}}}}}
			scope := storage.Scope{Topic: "jobs", Group: "mail", Partition: 1}
			if _, err := store.Inspect(t.Context(), scope); err == nil || store.incarnation != nil {
				t.Fatal("accepted incompatible partition")
			}
		})
	}
}

func TestTransportUsesOneHeadAndPreservesOwner(t *testing.T) {
	space := &messageSpace{info: group()}
	store := Store{space: space, bindings: map[string]*sdk.TopicMetadata{"jobs": {Digest: testPolicyDigest[:], Partitions: 2, Incarnation: []byte("cluster"), Groups: map[string][]string{"mail": {"whistle"}}}}}
	scope := storage.Scope{Topic: "jobs", Group: "mail", Partition: 1}
	token := bytes.Repeat([]byte{3}, 32)
	if err := store.Ack(t.Context(), scope, "worker", token); err == nil {
		t.Fatal("acked without pin")
	}
	if _, err := store.Inspect(t.Context(), scope); err != nil {
		t.Fatal(err)
	}
	want := sdk.Subscription{TopicID: "jobs", Group: "mail", Partition: 1, Consumer: "worker", MaxInFlight: 1, ClusterIncarnation: []byte("cluster")}
	space.err = connect.NewError(connect.CodeAborted, errors.New("changed epoch"))
	if err := store.Ack(t.Context(), scope, "worker", token); !errors.Is(err, storage.ErrAssignmentChanged) {
		t.Fatal(err)
	}
	space.err = errors.New("fenced")
	if err := store.Release(t.Context(), scope, "worker", 4); !errors.Is(err, space.err) || space.epoch != 4 || !reflect.DeepEqual(space.sub, want) {
		t.Fatalf("wrong release precondition: %v %+v", err, space)
	}
	space.sub = sdk.Subscription{}
	if err := store.Ack(t.Context(), scope, "worker", token); !errors.Is(err, space.err) ||
		!reflect.DeepEqual(space.sub, want) || !bytes.Equal(space.token, token) {
		t.Fatalf("unexpected Ack = %v, %+v", err, space)
	}
}

func delivery() *sdk.Delivery {
	event := &sdk.ClusterTopicEvent{
		Publication: &sdk.Publication{TopicId: "jobs", Key: []byte("publication/key"), Payload: []byte("payload")},
		EventId:     bytes.Repeat([]byte{7}, 32), Offset: 41, SourceUnixMillis: 1000, AcceptedUnixMillis: 1010,
	}
	return &sdk.Delivery{Events: []*sdk.ClusterTopicEvent{event}, AckToken: bytes.Repeat([]byte{3}, 32), NextOffset: 41, EndOffset: 43}
}

func TestReceiveSkipsEmptyFrames(t *testing.T) {
	d := delivery()
	got, err := decodeFrame("jobs", d)
	want := &storage.Frame{ID: d.Events[0].EventId, Payload: d.Events[0].Publication.Payload, Token: d.AckToken, Key: "publication/key", Offset: 41, Published: 1000, Appended: 1010}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%v: %v", got, err)
	}
	if empty, err := decodeFrame("jobs", &sdk.Delivery{AssignmentEpoch: 7}); err != nil || empty != nil {
		t.Fatal("readiness frame became an event")
	}
	if _, err := decodeFrame("jobs", nil); err == nil {
		t.Fatal("missing delivery")
	}
}

func TestSubscriptionMember(t *testing.T) {
	for _, epoch := range []uint64{0, 7} {
		m := storage.Member{Keyspace: "whistle.flint", Owner: "worker", Scope: storage.Scope{Topic: "jobs", Group: "mail", Partition: 1}, Incarnation: []byte("cluster"), Epoch: epoch}
		got := subscriptionMember(m)
		want := sdk.Subscription{TopicID: "jobs", Partition: 1, Group: "mail", Consumer: "worker", ClusterIncarnation: m.Incarnation, MaxInFlight: 1, WaitForAssignment: true, ExpectedAssignmentEpoch: &epoch}
		if !reflect.DeepEqual(got.Subscription, want) || got.Keyspace != m.Keyspace || got.MaxEvents != 1 || got.MaxBytes != 328192 {
			t.Fatal(got)
		}
	}
}

func TestReceiveDoesNotExposeMalformedFrames(t *testing.T) {
	for name, change := range map[string]func(*sdk.Delivery){
		"token without events": func(d *sdk.Delivery) { d.Events = nil },
		"events without token": func(d *sdk.Delivery) { d.AckToken = nil },
		"multiple events":      func(d *sdk.Delivery) { d.Events = append(d.Events, d.Events[0]) },
		"empty event":          func(d *sdk.Delivery) { d.Events[0] = nil },
		"missing ID":           func(d *sdk.Delivery) { d.Events[0].EventId = nil },
		"CDC":                  func(d *sdk.Delivery) { d.Events[0].Change = &sdk.Mutation{} },
		"gap":                  func(d *sdk.Delivery) { d.Events[0].Offset++ },
		"overflow":             func(d *sdk.Delivery) { d.Events[0].SourceUnixMillis = math.MaxUint64 },
		"wrong Topic":          func(d *sdk.Delivery) { d.Events[0].Publication.TopicId = "other" },
		"missing key":          func(d *sdk.Delivery) { d.Events[0].Publication.Key = nil },
		"oversized payload":    func(d *sdk.Delivery) { d.Events[0].Publication.Payload = make([]byte, maxPayloadBytes+1) },
	} {
		t.Run(name, func(t *testing.T) {
			d := delivery()
			change(d)
			frame, err := decodeFrame("jobs", d)
			if err == nil || frame != nil {
				t.Fatal("accepted malformed delivery")
			}
		})
	}
}

func TestRetentionFitsLargestPublication(t *testing.T) {
	// Hitch reserves an additional 32 bytes beyond the source event size.
	largest := &sdk.ClusterTopicEvent{
		EventId: make([]byte, 32), TransactionId: make([]byte, 32),
		CommitTs: math.MaxUint64, Offset: math.MaxUint64, SourceUnixMillis: math.MaxInt64, AcceptedUnixMillis: math.MaxInt64,
		Publication: &sdk.Publication{TopicId: strings.Repeat("a", 64), Key: make([]byte, maxPublicationKey), Payload: make([]byte, maxPayloadBytes)},
	}
	if proto.Size(largest)+32 > MinimumRetentionBytes {
		t.Fatal("insufficient retention or stream credit")
	}
}

func TestAssignmentError(t *testing.T) {
	for code, want := range map[connect.Code]error{
		connect.CodeUnavailable:      storage.ErrUnavailable,
		connect.CodeAborted:          storage.ErrAssignmentChanged,
		connect.CodePermissionDenied: nil,
		connect.CodeDeadlineExceeded: nil,
	} {
		source := connect.NewError(code, errors.New("assignment"))
		got := assignmentError(source)
		if !errors.Is(got, source) || connect.CodeOf(got) != code ||
			errors.Is(got, storage.ErrUnavailable) != (want == storage.ErrUnavailable) ||
			errors.Is(got, storage.ErrAssignmentChanged) != (want == storage.ErrAssignmentChanged) {
			t.Fatalf("status %s returned %v", code, got)
		}
	}
}

func TestReceiverLimits(t *testing.T) {
	limits := receiverLimits()
	if limits.MaxInFlight != 8 || limits.MaxEvents != 8 || limits.MaxBytes != 4<<20 || limits.MaxInFlight*MinimumRetentionBytes > limits.MaxBytes {
		t.Fatal(limits)
	}
	for _, err := range []error{sdk.ErrInvalidArgument, connect.NewError(connect.CodeInvalidArgument, errors.New("plan"))} {
		if !errors.Is(receiverError(err), storage.ErrInvalidReceiver) {
			t.Fatal("retryable invalid plan", err)
		}
	}
	if errors.Is(receiverError(sdk.ErrUnavailable), storage.ErrInvalidReceiver) {
		t.Fatal("unavailable classified as invalid plan")
	}
}
