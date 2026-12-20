// Package connectapi maps Whistle's public Connect RPCs to the broker.
package connectapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	"github.com/anaregdesign/whistle/server/internal/broker"
	"github.com/anaregdesign/whistle/server/internal/metrics"
	"github.com/anaregdesign/whistle/server/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
)

type api struct {
	broker *broker.Broker
}

func Handler(b *broker.Broker, ping func(context.Context) error, m *metrics.Metrics) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if ping(ctx) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	opts := []connect.HandlerOption{connect.WithReadMaxBytes(512 << 10), connect.WithSendMaxBytes(512 << 10)}
	if m != nil {
		mux.Handle("GET /metrics", m)
		opts = append(opts, connect.WithInterceptors(connect.UnaryInterceptorFunc(m.Intercept)))
	}
	prefix, service := pbconnect.NewWhistleServiceHandler(&api{b}, opts...)
	// Long polls must never consume all the slots needed to confirm deliveries.
	type pool struct {
		slots    chan struct{}
		rejected prometheus.Counter
	}
	newPool := func(name string, size int) pool {
		p := pool{slots: make(chan struct{}, size)}
		if m != nil {
			p.rejected = m.Pool(name, p.slots)
		}
		return p
	}
	polls, calls := newPool("pull", 32), newPool("calls", 32)
	settlements, operations := newPool("settlements", 16), newPool("operations", 8)
	mux.HandleFunc(prefix, func(w http.ResponseWriter, r *http.Request) {
		p := calls
		switch r.URL.Path {
		case pbconnect.WhistleServicePullProcedure:
			p = polls
		case pbconnect.WhistleServiceAckProcedure, pbconnect.WhistleServiceNackProcedure, pbconnect.WhistleServiceExtendLeaseProcedure:
			p = settlements
		case pbconnect.WhistleServiceRedriveProcedure, pbconnect.WhistleServiceDiscardProcedure,
			pbconnect.WhistleServiceSetPausedProcedure, pbconnect.WhistleServiceCancelScheduledProcedure:
			p = operations
		}
		select {
		case p.slots <- struct{}{}:
			defer func() { <-p.slots }()
		default:
			if p.rejected != nil {
				p.rejected.Inc()
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 512<<10)
		service.ServeHTTP(w, r)
	})
	return mux
}

func bearer(h http.Header) string {
	v := h.Values("Authorization")
	if len(v) != 1 {
		return ""
	}
	token, ok := strings.CutPrefix(v[0], "Bearer ")
	if !ok {
		return ""
	}
	return token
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

func call[Req, Res any](ctx context.Context, req *connect.Request[Req], f func(context.Context, string, *Req) (*Res, error)) (*connect.Response[Res], error) {
	token := bearer(req.Header())
	if token == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("missing bearer credential"))
	}
	ctx, cancel := context.WithTimeout(ctx, 22*time.Second)
	defer cancel()
	response, err := f(ctx, token, req.Msg)
	if err != nil {
		return nil, rpcError(err)
	}
	return connect.NewResponse(response), nil
}

func (a *api) Publish(ctx context.Context, req *connect.Request[pb.PublishRequest]) (*connect.Response[pb.PublishResponse], error) {
	return call(ctx, req, a.broker.Publish)
}

func (a *api) LookupPublish(ctx context.Context, req *connect.Request[pb.LookupPublishRequest]) (*connect.Response[pb.PublishResponse], error) {
	return call(ctx, req, a.broker.LookupPublish)
}

func (a *api) CancelScheduled(ctx context.Context, req *connect.Request[pb.CancelScheduledRequest]) (*connect.Response[pb.CancelScheduledResponse], error) {
	return call(ctx, req, a.broker.CancelScheduled)
}

func (a *api) Pull(ctx context.Context, req *connect.Request[pb.PullRequest]) (*connect.Response[pb.PullResponse], error) {
	return call(ctx, req, a.broker.Pull)
}

func (a *api) Ack(ctx context.Context, req *connect.Request[pb.AckRequest]) (*connect.Response[pb.AckResponse], error) {
	return call(ctx, req, a.broker.Ack)
}

func (a *api) Nack(ctx context.Context, req *connect.Request[pb.NackRequest]) (*connect.Response[pb.NackResponse], error) {
	return call(ctx, req, a.broker.Nack)
}

func (a *api) ExtendLease(ctx context.Context, req *connect.Request[pb.ExtendLeaseRequest]) (*connect.Response[pb.ExtendLeaseResponse], error) {
	return call(ctx, req, a.broker.ExtendLease)
}

func (a *api) GetSubscription(ctx context.Context, req *connect.Request[pb.GetSubscriptionRequest]) (*connect.Response[pb.GetSubscriptionResponse], error) {
	return call(ctx, req, a.broker.GetSubscription)
}

func (a *api) SetPaused(ctx context.Context, req *connect.Request[pb.SetPausedRequest]) (*connect.Response[pb.SetPausedResponse], error) {
	return call(ctx, req, a.broker.SetPaused)
}

func (a *api) GetProgress(ctx context.Context, req *connect.Request[pb.GetProgressRequest]) (*connect.Response[pb.GetProgressResponse], error) {
	return call(ctx, req, a.broker.GetProgress)
}

func (a *api) GetEvent(ctx context.Context, req *connect.Request[pb.GetEventRequest]) (*connect.Response[pb.GetEventResponse], error) {
	return call(ctx, req, a.broker.GetEvent)
}

func (a *api) ListDeliveryHistory(ctx context.Context, req *connect.Request[pb.ListDeliveryHistoryRequest]) (*connect.Response[pb.ListDeliveryHistoryResponse], error) {
	return call(ctx, req, a.broker.ListDeliveryHistory)
}

func (a *api) ListDeadLetters(ctx context.Context, req *connect.Request[pb.ListDeadLettersRequest]) (*connect.Response[pb.ListDeadLettersResponse], error) {
	return call(ctx, req, a.broker.ListDeadLetters)
}

func (a *api) GetDeadLetter(ctx context.Context, req *connect.Request[pb.GetDeadLetterRequest]) (*connect.Response[pb.GetDeadLetterResponse], error) {
	return call(ctx, req, a.broker.GetDeadLetter)
}

func (a *api) Redrive(ctx context.Context, req *connect.Request[pb.RedriveRequest]) (*connect.Response[pb.RedriveResponse], error) {
	return call(ctx, req, a.broker.Redrive)
}

func (a *api) Discard(ctx context.Context, req *connect.Request[pb.DiscardRequest]) (*connect.Response[pb.DiscardResponse], error) {
	return call(ctx, req, a.broker.Discard)
}
