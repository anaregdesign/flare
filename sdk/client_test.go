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
	"github.com/anaregdesign/whistle/sdk"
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

func (s service) Pull(_ context.Context, req *connect.Request[pb.PullRequest]) (*connect.Response[pb.PullResponse], error) {
	if req.Msg.Subscription != "mail" || req.Msg.Lane != sdk.LaneNormal || req.Msg.Partition != 1 {
		s.t.Error("incorrect Pull route")
	}
	if req.Msg.Consumer == "idle" {
		return connect.NewResponse(&pb.PullResponse{}), nil
	}
	return connect.NewResponse(&pb.PullResponse{Delivery: delivery(), Receipt: receiptForDelivery()}), nil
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
