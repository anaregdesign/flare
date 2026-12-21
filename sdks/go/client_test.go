package sdk_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	"github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/proto"
)

func delivery() *sdk.Delivery {
	return &sdk.Delivery{
		Message: &sdk.Message{
			Topic: "jobs", Id: "mail-a", Data: []byte{0, 1, 255}, Source: "flint",
			Attributes: map[string]string{"lang": "ja"},
		},
		Subscription: "mail", Lane: sdk.LaneNormal, PublicationId: "publication-a",
		Partition: 1, Offset: 5, TransportEventId: bytes.Repeat([]byte{1}, 32),
		Origin: &sdk.Origin{
			Partition: 1, Offset: 5, EventId: bytes.Repeat([]byte{1}, 32),
			PublishedAt: 100, AppendedAt: 101,
		},
		Attempt: 1, Deadline: 31000, DeliveryId: "attempt-a",
	}
}

func receiptForDelivery() *sdk.Receipt {
	return &sdk.Receipt{
		Lane: sdk.LaneNormal, PublicationId: "publication-a", DeliveryId: "attempt-a",
		Subscription: "mail", Partition: 1, Consumer: "worker", AckToken: bytes.Repeat([]byte{2}, 32),
	}
}

type service struct {
	pbconnect.UnimplementedWhistleServiceHandler
	t *testing.T
}

func (s service) Publish(_ context.Context, req *connect.Request[pb.PublishRequest]) (*connect.Response[pb.PublishResponse], error) {
	if !proto.Equal(req.Msg.Message, delivery().Message) {
		s.t.Error("message changed")
	}
	return connect.NewResponse(&pb.PublishResponse{Topic: "jobs", Id: "mail-a", PublicationId: "publication-a", Duplicate: true}), nil
}

func (s service) LookupPublish(_ context.Context, req *connect.Request[pb.LookupPublishRequest]) (*connect.Response[pb.PublishResponse], error) {
	if req.Msg.Topic != "jobs" || req.Msg.Id != "mail-a" {
		s.t.Error("incorrect lookup")
	}
	return connect.NewResponse(&pb.PublishResponse{Topic: "jobs", Id: "mail-a", PublicationId: "publication-a", Duplicate: true}), nil
}

func (s service) CancelScheduled(_ context.Context, req *connect.Request[pb.CancelScheduledRequest]) (*connect.Response[pb.CancelScheduledResponse], error) {
	if req.Msg.PublicationId != "publication-b" {
		s.t.Error("incorrect cancellation")
	}
	return connect.NewResponse(&pb.CancelScheduledResponse{PublicationId: "publication-b", State: sdk.StateCanceled, CanceledAt: 800, Actor: "publisher"}), nil
}

func (s service) GetSubscription(_ context.Context, req *connect.Request[pb.GetSubscriptionRequest]) (*connect.Response[pb.GetSubscriptionResponse], error) {
	if req.Msg.Subscription != "mail" {
		s.t.Error("incorrect Subscription")
	}
	return connect.NewResponse(&pb.GetSubscriptionResponse{Subscription: "mail", Revision: 3, MaxInFlight: 12, InFlight: 2, MinIntervalMillis: 25, NextAllowedAt: 900}), nil
}

func (s service) SetPaused(_ context.Context, req *connect.Request[pb.SetPausedRequest]) (*connect.Response[pb.SetPausedResponse], error) {
	if req.Msg.Subscription != "mail" || req.Msg.ExpectedRevision != 3 || req.Msg.OperationId != "stop" || !req.Msg.Paused {
		s.t.Error("incorrect pause operation")
	}
	return connect.NewResponse(&pb.SetPausedResponse{Subscription: "mail", Paused: true, Revision: 4, OperationId: "stop", Actor: "ops", RecordedAt: 850}), nil
}

func (s service) ExtendLease(_ context.Context, req *connect.Request[pb.ExtendLeaseRequest]) (*connect.Response[pb.ExtendLeaseResponse], error) {
	if !proto.Equal(req.Msg.Receipt, receiptForDelivery()) || req.Msg.Deadline != 60000 {
		s.t.Error("incorrect extension request")
	}
	return connect.NewResponse(&pb.ExtendLeaseResponse{Deadline: 61000}), nil
}

func (s service) Pull(_ context.Context, req *connect.Request[pb.PullRequest]) (*connect.Response[pb.PullResponse], error) {
	if req.Msg.Subscription != "mail" || req.Msg.Lane != sdk.LaneNormal || req.Msg.Partition != 1 {
		s.t.Error("incorrect Pull route")
	}
	if req.Msg.Consumer == "idle" {
		return connect.NewResponse(&pb.PullResponse{}), nil
	}
	d, receipt := delivery(), receiptForDelivery()
	if req.Msg.Consumer == "push" {
		d.PushDeadline = d.Deadline
		receipt.Consumer = "push"
	}
	return connect.NewResponse(&pb.PullResponse{Delivery: d, Receipt: receipt}), nil
}

func (s service) Ack(_ context.Context, req *connect.Request[pb.AckRequest]) (*connect.Response[pb.AckResponse], error) {
	if !proto.Equal(req.Msg.Receipt, receiptForDelivery()) {
		s.t.Error("ack changed")
	}
	return connect.NewResponse(&pb.AckResponse{Disposition: sdk.StateAcknowledged, SettledNext: 6}), nil
}

func (s service) GetProgress(_ context.Context, req *connect.Request[pb.GetProgressRequest]) (*connect.Response[pb.GetProgressResponse], error) {
	if req.Msg.Subscription == "denied" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("denied"))
	}
	if req.Msg.Subscription != "mail" || req.Msg.Lane != sdk.LaneNormal || req.Msg.Partition != 1 {
		s.t.Error("incorrect GetProgress route")
	}
	return connect.NewResponse(&pb.GetProgressResponse{
		Topic: "jobs", Subscription: "mail", Partition: 1, Partitions: 2, Lane: sdk.LaneNormal,
		HitchNext: 5, SettledNext: 6, CleanupLag: 1, Backlog: 2, EndOffset: 8,
	}), nil
}

func TestClient(t *testing.T) {
	_, handler := pbconnect.NewWhistleServiceHandler(service{t: t})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer example" {
			t.Errorf("missing token on %s", r.URL.Path)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	client, err := sdk.NewClient(server.Client(), server.URL+"/", "example")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	receipt, err := client.Publish(ctx, delivery().Message)
	if err != nil || !receipt.GetDuplicate() {
		t.Fatalf("Publish = %v, %v", receipt, err)
	}
	lookup, err := client.LookupPublish(ctx, "jobs", "mail-a")
	if err != nil || !proto.Equal(lookup, receipt) {
		t.Fatalf("LookupPublish = %v, %v", lookup, err)
	}
	canceled, err := client.CancelScheduled(ctx, "publication-b")
	if err != nil || canceled.CanceledAt != 800 || canceled.Actor != "publisher" {
		t.Fatalf("CancelScheduled = %v, %v", canceled, err)
	}
	sub, err := client.GetSubscription(ctx, "mail")
	if err != nil || sub.MaxInFlight != 12 || sub.InFlight != 2 || sub.MinIntervalMillis != 25 || sub.NextAllowedAt != 900 {
		t.Fatalf("GetSubscription = %v, %v", sub, err)
	}
	paused, err := client.SetPaused(ctx, &sdk.SetPausedRequest{Subscription: sub.Subscription, ExpectedRevision: sub.Revision, OperationId: "stop", Paused: true})
	if err != nil || !paused.Paused || paused.Revision != 4 || paused.Actor != "ops" || paused.RecordedAt != 850 {
		t.Fatalf("SetPaused = %v, %v", paused, err)
	}
	if _, err := client.Pull(ctx, "mail", sdk.LaneNormal, 1, "push"); err == nil {
		t.Fatal("accepted Push deadline on Pull")
	}
	poll, err := client.Pull(ctx, "mail", sdk.LaneNormal, 1, "idle")
	if err != nil || poll == nil || poll.Delivery != nil || poll.Receipt != nil {
		t.Fatalf("empty poll = %v, %v", poll, err)
	}
	if _, err := client.Pull(ctx, "mail", sdk.LaneNormal, 1, "other"); err == nil {
		t.Fatal("accepted ACK for another consumer")
	}
	poll, err = client.Pull(ctx, "mail", sdk.LaneNormal, 1, "worker")
	if err != nil || !proto.Equal(poll.GetDelivery(), delivery()) || !proto.Equal(poll.GetReceipt(), receiptForDelivery()) {
		t.Fatalf("Pull = %v, %v", poll, err)
	}
	extended, err := client.ExtendLease(ctx, poll.Receipt, 60000)
	if err != nil || extended.Deadline != 61000 {
		t.Fatalf("ExtendLease = %v, %v", extended, err)
	}
	if _, err := client.ExtendLease(ctx, nil, 60000); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("nil receipt = %v", err)
	}
	confirmed, err := client.Ack(ctx, poll.Receipt)
	if err != nil || confirmed.GetSettledNext() != 6 {
		t.Fatalf("Ack = %v, %v", confirmed, err)
	}
	progress, err := client.GetProgress(ctx, "mail", sdk.LaneNormal, 1)
	if err != nil || progress.GetSettledNext() != 6 || progress.GetEndOffset() != 8 {
		t.Fatalf("GetProgress = %v, %v", progress, err)
	}
	if _, err := client.GetProgress(ctx, "denied", sdk.LaneNormal, 1); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("expected Connect error, got %v", err)
	}
	if _, err := client.Ack(ctx, nil); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("nil ack = %v", err)
	}
}

func TestNewClient(t *testing.T) {
	for _, endpoint := range []string{
		"https://:443", "https://user@host", "https://host?key=x", "https://host#x", "https://host:99999",
		"http://localhost", "http://127.0.0.1.example", "http://192.168.1.1", "file:///example",
	} {
		if _, err := sdk.NewClient(nil, endpoint, "secret"); err == nil {
			t.Errorf("accepted %s", endpoint)
		}
	}
	for _, token := range []string{"", "secret\r\nX-Foo: bad", "Bearer secret"} {
		if _, err := sdk.NewClient(nil, "https://example.org", token); err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("expected safe error, got %v", err)
		}
	}
	if _, err := sdk.NewClient(nil, "http://[::1]:8080", "test"); err != nil {
		t.Fatal(err)
	}
}

func TestClientRefusesRedirects(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			t.Error("followed redirect")
			return
		}
		http.Redirect(w, r, "/redirect", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	httpClient := server.Client()
	client, err := sdk.NewClient(httpClient, server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Publish(t.Context(), delivery().Message); err == nil {
		t.Error("accepted redirect as a publication receipt")
	}
	if httpClient.CheckRedirect != nil {
		t.Error("changed caller's redirect policy")
	}
}

func TestServiceBinding(t *testing.T) {
	if _, err := sdk.NewServiceClient(nil, "publisher"); err == nil {
		t.Fatal("accepted missing service")
	}
	for _, token := range []string{"", "bad\ntoken", strings.Repeat("a", 4097)} {
		if _, err := sdk.NewServiceClient(service{t: t}, token); err == nil {
			t.Fatal("accepted invalid token")
		}
	}
	c, err := sdk.NewServiceClient(service{t: t}, "publisher")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Publish(t.Context(), delivery().Message); err != nil {
		t.Fatal(err)
	}
}
