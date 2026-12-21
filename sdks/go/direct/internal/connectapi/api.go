// Package connectapi maps Whistle's public Connect RPCs to the broker.
package connectapi

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/identity"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/metrics"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"
)

const maxBytes = 512 << 10

type pool struct {
	slots    chan struct{}
	rejected prometheus.Counter
}

func (p pool) acquire() bool {
	select {
	case p.slots <- struct{}{}:
		return true
	default:
		if p.rejected != nil {
			p.rejected.Inc()
		}
		return false
	}
}

// Service owns one set of admission pools for both entry points. The HTTP
// handler reserves before decoding, while a local call reserves on entry.
type Service struct {
	brokers                               map[string]*broker.Broker
	path                                  string
	handler                               http.Handler
	polls, calls, settlements, operations pool
	ctx                                   context.Context
	cancel                                context.CancelFunc
	mu                                    sync.Mutex
	active                                sync.WaitGroup
}

type callerKey struct{}

type api struct {
	caller  string
	service *Service
	local   bool
}

func New(b map[string]*broker.Broker, m *metrics.Metrics) *Service {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{brokers: b, ctx: ctx, cancel: cancel}
	opts := []connect.HandlerOption{connect.WithReadMaxBytes(maxBytes), connect.WithSendMaxBytes(maxBytes)}
	if m != nil {
		opts = append(opts, connect.WithInterceptors(connect.UnaryInterceptorFunc(m.Intercept)))
	}
	prefix, handler := pbconnect.NewWhistleServiceHandler(&api{service: s}, opts...)
	s.path = prefix
	newPool := func(name string, size int) pool {
		p := pool{slots: make(chan struct{}, size)}
		if m != nil {
			p.rejected = m.Pool(name, p.slots)
		}
		return p
	}
	s.polls, s.calls = newPool("pull", 32), newPool("calls", 32)
	s.settlements, s.operations = newPool("settlements", 16), newPool("operations", 8)
	s.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := s.selectPool(r.URL.Path)
		if !p.acquire() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		defer func() { <-p.slots }()
		r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
		ctx := context.WithValue(r.Context(), callerKey{}, identity.ClientIdentity(r.TLS))
		handler.ServeHTTP(w, r.WithContext(ctx))
	})
	return s
}

func (s *Service) selectPool(path string) pool {
	switch path {
	case pbconnect.WhistleServicePullProcedure:
		return s.polls
	case pbconnect.WhistleServiceAckProcedure, pbconnect.WhistleServiceNackProcedure, pbconnect.WhistleServiceExtendLeaseProcedure:
		return s.settlements
	case pbconnect.WhistleServiceRedriveProcedure, pbconnect.WhistleServiceDiscardProcedure, pbconnect.WhistleServiceSetPausedProcedure, pbconnect.WhistleServiceCancelScheduledProcedure:
		return s.operations
	default:
		return s.calls
	}
}

func (s *Service) Handler() (string, http.Handler) { return s.path, s.handler }
func (s *Service) Local(caller string) pbconnect.WhistleServiceClient {
	return &api{service: s, local: true, caller: caller}
}

// Close prevents new calls and interrupts pending broker operations.
// The host owns draining its HTTP listener and any body readers.
func (s *Service) Close() {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	s.active.Wait()
}

func (s *Service) enter() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return false
	}
	s.active.Add(1)
	return true
}

// Never include storage diagnostics, request bytes or secrets in a public error.
func rpcError(err error) error {
	switch {
	case errors.Is(err, broker.ErrInvalid):
		return connect.NewError(connect.CodeInvalidArgument, broker.ErrInvalid)
	case errors.Is(err, broker.ErrDenied):
		return connect.NewError(connect.CodePermissionDenied, broker.ErrDenied)
	case errors.Is(err, broker.ErrUsed):
		return connect.NewError(connect.CodeAlreadyExists, broker.ErrUsed)
	case errors.Is(err, broker.ErrStale):
		return connect.NewError(connect.CodeFailedPrecondition, broker.ErrStale)
	case errors.Is(err, broker.ErrMissing):
		return connect.NewError(connect.CodeNotFound, broker.ErrMissing)
	case errors.Is(err, storage.ErrFull):
		return connect.NewError(connect.CodeResourceExhausted, storage.ErrFull)
	case errors.Is(err, storage.ErrUnknown):
		return connect.NewError(connect.CodeUnknown, storage.ErrUnknown)
	case errors.Is(err, storage.ErrConflict):
		return connect.NewError(connect.CodeAborted, storage.ErrConflict)
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	}
	switch connect.CodeOf(err) {
	case connect.CodeResourceExhausted:
		return connect.NewError(connect.CodeResourceExhausted, errors.New("capacity exhausted"))
	case connect.CodeFailedPrecondition, connect.CodeAborted, connect.CodePermissionDenied, connect.CodeInvalidArgument:
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("operation rejected by store"))
	}
	return connect.NewError(connect.CodeUnavailable, errors.New("store unavailable"))
}

func call[Req, Res any](a *api, path string, ctx context.Context, req *connect.Request[Req], f func(*broker.Broker, context.Context, string, *Req) (*Res, error)) (*connect.Response[Res], error) {
	s := a.service
	if !s.enter() {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("Whistle runtime closed"))
	}
	defer s.active.Done()
	if err := ctx.Err(); err != nil {
		return nil, rpcError(err)
	}
	if a.local {
		ctx = metrics.WithDirectMethod(ctx, path)
		p := s.selectPool(path)
		if !p.acquire() {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("Whistle admission exhausted"))
		}
		defer func() { <-p.slots }()
		// An in-process message still has to satisfy the Protobuf wire contract.
		msg := any(req.Msg).(proto.Message)
		if proto.Size(msg) > maxBytes {
			return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("oversized request"))
		}
		if _, err := proto.Marshal(msg); err != nil {
			return nil, connect.NewError(connect.CodeInternal, errors.New("invalid Protobuf request"))
		}
	}
	caller := a.caller
	if !a.local {
		caller, _ = ctx.Value(callerKey{}).(string)
	}
	if caller == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("verified client URI required"))
	}
	ctx, cancel := context.WithTimeout(ctx, 22*time.Second)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	namespace := any(req.Msg).(interface{ GetNamespace() string }).GetNamespace()
	b := s.brokers[namespace]
	if b == nil {
		return nil, rpcError(broker.ErrInvalid)
	}
	response, err := f(b, ctx, caller, req.Msg)
	if err != nil {
		return nil, rpcError(err)
	}
	if a.local && proto.Size(any(response).(proto.Message)) > maxBytes {
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("oversized response"))
	}
	return connect.NewResponse(response), nil
}

func (a *api) Publish(ctx context.Context, req *connect.Request[pb.PublishRequest]) (*connect.Response[pb.PublishResponse], error) {
	return call(a, pbconnect.WhistleServicePublishProcedure, ctx, req, (*broker.Broker).Publish)
}

func (a *api) LookupPublish(ctx context.Context, req *connect.Request[pb.LookupPublishRequest]) (*connect.Response[pb.PublishResponse], error) {
	return call(a, pbconnect.WhistleServiceLookupPublishProcedure, ctx, req, (*broker.Broker).LookupPublish)
}

func (a *api) CancelScheduled(ctx context.Context, req *connect.Request[pb.CancelScheduledRequest]) (*connect.Response[pb.CancelScheduledResponse], error) {
	return call(a, pbconnect.WhistleServiceCancelScheduledProcedure, ctx, req, (*broker.Broker).CancelScheduled)
}

func (a *api) Pull(ctx context.Context, req *connect.Request[pb.PullRequest]) (*connect.Response[pb.PullResponse], error) {
	return call(a, pbconnect.WhistleServicePullProcedure, ctx, req, (*broker.Broker).Pull)
}

func (a *api) Ack(ctx context.Context, req *connect.Request[pb.AckRequest]) (*connect.Response[pb.AckResponse], error) {
	return call(a, pbconnect.WhistleServiceAckProcedure, ctx, req, (*broker.Broker).Ack)
}

func (a *api) Nack(ctx context.Context, req *connect.Request[pb.NackRequest]) (*connect.Response[pb.NackResponse], error) {
	return call(a, pbconnect.WhistleServiceNackProcedure, ctx, req, (*broker.Broker).Nack)
}

func (a *api) ExtendLease(ctx context.Context, req *connect.Request[pb.ExtendLeaseRequest]) (*connect.Response[pb.ExtendLeaseResponse], error) {
	return call(a, pbconnect.WhistleServiceExtendLeaseProcedure, ctx, req, (*broker.Broker).ExtendLease)
}

func (a *api) GetSubscription(ctx context.Context, req *connect.Request[pb.GetSubscriptionRequest]) (*connect.Response[pb.GetSubscriptionResponse], error) {
	return call(a, pbconnect.WhistleServiceGetSubscriptionProcedure, ctx, req, (*broker.Broker).GetSubscription)
}

func (a *api) SetPaused(ctx context.Context, req *connect.Request[pb.SetPausedRequest]) (*connect.Response[pb.SetPausedResponse], error) {
	return call(a, pbconnect.WhistleServiceSetPausedProcedure, ctx, req, (*broker.Broker).SetPaused)
}

func (a *api) GetProgress(ctx context.Context, req *connect.Request[pb.GetProgressRequest]) (*connect.Response[pb.GetProgressResponse], error) {
	return call(a, pbconnect.WhistleServiceGetProgressProcedure, ctx, req, (*broker.Broker).GetProgress)
}

func (a *api) GetEvent(ctx context.Context, req *connect.Request[pb.GetEventRequest]) (*connect.Response[pb.GetEventResponse], error) {
	return call(a, pbconnect.WhistleServiceGetEventProcedure, ctx, req, (*broker.Broker).GetEvent)
}

func (a *api) ListDeliveryHistory(ctx context.Context, req *connect.Request[pb.ListDeliveryHistoryRequest]) (*connect.Response[pb.ListDeliveryHistoryResponse], error) {
	return call(a, pbconnect.WhistleServiceListDeliveryHistoryProcedure, ctx, req, (*broker.Broker).ListDeliveryHistory)
}

func (a *api) ListDeadLetters(ctx context.Context, req *connect.Request[pb.ListDeadLettersRequest]) (*connect.Response[pb.ListDeadLettersResponse], error) {
	return call(a, pbconnect.WhistleServiceListDeadLettersProcedure, ctx, req, (*broker.Broker).ListDeadLetters)
}

func (a *api) GetDeadLetter(ctx context.Context, req *connect.Request[pb.GetDeadLetterRequest]) (*connect.Response[pb.GetDeadLetterResponse], error) {
	return call(a, pbconnect.WhistleServiceGetDeadLetterProcedure, ctx, req, (*broker.Broker).GetDeadLetter)
}

func (a *api) Redrive(ctx context.Context, req *connect.Request[pb.RedriveRequest]) (*connect.Response[pb.RedriveResponse], error) {
	return call(a, pbconnect.WhistleServiceRedriveProcedure, ctx, req, (*broker.Broker).Redrive)
}

func (a *api) Discard(ctx context.Context, req *connect.Request[pb.DiscardRequest]) (*connect.Response[pb.DiscardResponse], error) {
	return call(a, pbconnect.WhistleServiceDiscardProcedure, ctx, req, (*broker.Broker).Discard)
}
