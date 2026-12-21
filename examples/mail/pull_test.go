package main

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/proto"
)

type mailService struct {
	pbconnect.UnimplementedWhistleServiceHandler
	t        *testing.T
	decision chan sdk.Reason
	receipt  *sdk.Receipt
	invalid  bool
}

func (s *mailService) Pull(ctx context.Context, r *connect.Request[pb.PullRequest]) (*connect.Response[pb.PullResponse], error) {
	if r.Msg.Consumer == "" || r.Msg.Subscription != "mail" || r.Msg.Partition != 0 || r.Msg.Lane != sdk.LaneRedrive {
		s.t.Error("incorrect Pull route")
	}
	if s.receipt != nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("test complete"))
	}
	d := sample()
	d.Lane = sdk.LaneRedrive
	d.Cycle = 1
	d.TransportEventId[0] = 1
	if s.invalid {
		d.Message.Type = "unknown"
	}
	s.receipt = &sdk.Receipt{Namespace: "flint",
		Subscription: d.Subscription, Lane: d.Lane, Consumer: r.Msg.Consumer, PublicationId: d.PublicationId,
		DeliveryId: d.DeliveryId, Cycle: d.Cycle, AckToken: make([]byte, 32),
	}
	return connect.NewResponse(&pb.PullResponse{Delivery: d, Receipt: s.receipt}), nil
}

func (s *mailService) Ack(_ context.Context, r *connect.Request[pb.AckRequest]) (*connect.Response[pb.AckResponse], error) {
	if !proto.Equal(r.Msg.Receipt, s.receipt) {
		s.t.Error("receipt changed")
	}
	s.decision <- 0
	return connect.NewResponse(&pb.AckResponse{Disposition: sdk.StateAcknowledged, SettledNext: 1}), nil
}
func (s *mailService) Nack(_ context.Context, r *connect.Request[pb.NackRequest]) (*connect.Response[pb.NackResponse], error) {
	if !proto.Equal(r.Msg.Receipt, s.receipt) {
		s.t.Error("receipt changed")
	}
	s.decision <- r.Msg.ReasonCode
	return connect.NewResponse(&pb.NackResponse{Disposition: sdk.StateRetryWaiting}), nil
}

func TestPullDisposition(t *testing.T) {
	for _, reason := range []sdk.Reason{0, sdk.ReasonInvalidData, sdk.ReasonDependencyFailure} {
		t.Run(reason.String(), func(t *testing.T) {
			w := testWorker(t)
			if reason == 0 {
				// An expired job is durably skipped.
				save(t, w, job{"sender@example.invalid", "user@example.invalid", "old", "body", time.Now().Add(-time.Minute)})
			}
			s := &mailService{t: t, decision: make(chan sdk.Reason, 1), invalid: reason == sdk.ReasonInvalidData}
			_, handler := pbconnect.NewWhistleServiceHandler(s)
			server := httptest.NewTLSServer(handler)
			defer server.Close()
			c, err := sdk.NewClient(server.Client(), server.URL, "flint")
			if err != nil {
				t.Fatal(err)
			}
			if err = w.pull(t.Context(), c, sdk.LaneRedrive); connect.CodeOf(err) != connect.CodeUnavailable {
				t.Fatalf("worker returned %v", err)
			}
			select {
			case got := <-s.decision:
				if got != reason {
					t.Fatalf("decision %s, expected %s", got, reason)
				}
			default:
				t.Fatal("worker did not settle the attempt")
			}
		})
	}
}
