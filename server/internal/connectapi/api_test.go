package connectapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	"github.com/anaregdesign/whistle/server/internal/broker"
	"github.com/anaregdesign/whistle/server/internal/metrics"
	"github.com/anaregdesign/whistle/server/internal/storage"
)

func TestProbes(t *testing.T) {
	var pingCtx context.Context
	var failure error
	h := Handler(&broker.Broker{}, func(ctx context.Context) error {
		pingCtx = ctx
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 2*time.Second {
			t.Error("unbounded readiness ping")
		}
		return failure
	}, nil)
	check := func(path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want || w.Body.Len() != 0 {
			t.Fatalf("%s returned %d, %q", path, w.Code, w.Body.String())
		}
	}
	check("/livez", http.StatusNoContent)
	if pingCtx != nil {
		t.Fatal("liveness contacted storage")
	}
	check("/readyz", http.StatusNoContent)
	if pingCtx == nil || !errors.Is(pingCtx.Err(), context.Canceled) {
		t.Fatal("missing or uncanceled readiness ping")
	}
	failure = errors.New("secret storage failure")
	check("/readyz", http.StatusServiceUnavailable)
	check("/livez", http.StatusNoContent)
}

func jsonRPC(path string, body io.Reader) *http.Request {
	r := httptest.NewRequest(http.MethodPost, path, body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Connect-Protocol-Version", "1")
	return r
}

func TestEveryRPCRequiresCredentials(t *testing.T) {
	h := Handler(&broker.Broker{}, nil, nil)
	service := pb.File_whistle_v1_whistle_proto.Services().ByName("WhistleService")
	for i := range service.Methods().Len() {
		path := "/" + string(service.FullName()) + "/" + string(service.Methods().Get(i).Name())
		for _, headers := range [][]string{nil, {"Basic secret"}, {"Bearer "}, {"Bearer secret", "Bearer second"}} {
			r := jsonRPC(path, strings.NewReader("{}"))
			for _, v := range headers {
				r.Header.Add("Authorization", v)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusUnauthorized || strings.Contains(w.Body.String(), "secret") {
				t.Errorf("%s returned %d, %q", path, w.Code, w.Body.String())
			}
		}
	}
}

func TestCredentialPassedToBroker(t *testing.T) {
	req := connect.NewRequest(&pb.PublishRequest{Message: &pb.Message{Id: "a"}})
	req.Header().Set("Authorization", "Bearer token")
	res, err := call(t.Context(), req, func(_ context.Context, token string, in *pb.PublishRequest) (*pb.PublishResponse, error) {
		if token != "token" || in.Message.Id != "a" {
			t.Fatal("unexpected broker arguments")
		}
		return &pb.PublishResponse{Id: in.Message.Id}, nil
	})
	if err != nil || res.Msg.Id != "a" {
		t.Fatalf("unexpected response %v, %v", res, err)
	}
	server := httptest.NewServer(Handler(&broker.Broker{}, nil, nil))
	defer server.Close()
	client := pbconnect.NewWhistleServiceClient(server.Client(), server.URL)
	req.Msg.Message.Topic, req.Msg.Message.Data = "jobs", []byte("private")
	_, err = client.Publish(t.Context(), req)
	if connect.CodeOf(err) != connect.CodePermissionDenied || strings.Contains(err.Error(), "private") {
		t.Fatalf("unexpected permission error %v", err)
	}
}

func TestPublicErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code connect.Code
	}{
		{broker.ErrInvalid, connect.CodeInvalidArgument},
		{broker.ErrDenied, connect.CodePermissionDenied},
		{broker.ErrUsed, connect.CodeAlreadyExists},
		{broker.ErrStale, connect.CodeFailedPrecondition},
		{broker.ErrMissing, connect.CodeNotFound},
		{storage.ErrFull, connect.CodeResourceExhausted},
		{storage.ErrUnknown, connect.CodeUnknown},
		{storage.ErrConflict, connect.CodeAborted},
		{context.Canceled, connect.CodeCanceled},
		{context.DeadlineExceeded, connect.CodeDeadlineExceeded},
		{connect.NewError(connect.CodeResourceExhausted, errors.New("secret")), connect.CodeResourceExhausted},
		{connect.NewError(connect.CodeInvalidArgument, errors.New("secret")), connect.CodeFailedPrecondition},
		{errors.New("secret"), connect.CodeUnavailable},
	} {
		err := rpcError(fmt.Errorf("secret: %w", tc.err))
		if err == nil || connect.CodeOf(err) != tc.code || strings.Contains(err.Error(), "secret") {
			t.Errorf("expected sanitized %v, got %v", tc.code, err)
		}
	}
}

func TestOversizedCompressedRequest(t *testing.T) {
	server := httptest.NewServer(Handler(&broker.Broker{}, nil, nil))
	defer server.Close()
	client := pbconnect.NewWhistleServiceClient(server.Client(), server.URL, connect.WithSendGzip())
	req := connect.NewRequest(&pb.PublishRequest{Message: &pb.Message{Data: make([]byte, 512<<10)}})
	req.Header().Set("Authorization", "Bearer token")
	if _, err := client.Publish(t.Context(), req); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("expected decompression limit, got %v", err)
	}
}

type pausedBody struct {
	once    sync.Once
	started chan<- struct{}
	release <-chan struct{}
	io.Reader
}

func (b *pausedBody) Read(p []byte) (int, error) {
	b.once.Do(func() { b.started <- struct{}{}; <-b.release })
	return b.Reader.Read(p)
}

// Stop in request decoding so no broker or timing assumption is required.
func fillPool(t *testing.T, h http.Handler, path string, slots int) {
	t.Helper()
	entered := make(chan struct{}, slots)
	release := make(chan struct{})
	var workers sync.WaitGroup
	t.Cleanup(func() { close(release); workers.Wait() })
	for range slots {
		workers.Go(func() {
			r := jsonRPC(path, &pausedBody{started: entered, release: release, Reader: strings.NewReader("{}")})
			h.ServeHTTP(httptest.NewRecorder(), r)
		})
	}
	timeout := time.After(5 * time.Second)
	for range slots {
		select {
		case <-entered:
		case <-timeout:
			t.Fatalf("%s did not fill its admission pool", path)
		}
	}
}

func TestPullPressurePreservesSettlementAndOperatorAdmission(t *testing.T) {
	h := Handler(&broker.Broker{}, nil, metrics.New("scrape"))
	fillPool(t, h, pbconnect.WhistleServicePullProcedure, 32)
	for path, want := range map[string]int{
		pbconnect.WhistleServicePullProcedure:            http.StatusServiceUnavailable,
		pbconnect.WhistleServicePublishProcedure:         http.StatusUnauthorized,
		pbconnect.WhistleServiceAckProcedure:             http.StatusUnauthorized,
		pbconnect.WhistleServiceNackProcedure:            http.StatusUnauthorized,
		pbconnect.WhistleServiceExtendLeaseProcedure:     http.StatusUnauthorized,
		pbconnect.WhistleServiceGetSubscriptionProcedure: http.StatusUnauthorized,
		pbconnect.WhistleServiceSetPausedProcedure:       http.StatusUnauthorized,
		pbconnect.WhistleServiceCancelScheduledProcedure: http.StatusUnauthorized,
		pbconnect.WhistleServiceLookupPublishProcedure:   http.StatusUnauthorized,
		pbconnect.WhistleServiceRedriveProcedure:         http.StatusUnauthorized,
		pbconnect.WhistleServiceDiscardProcedure:         http.StatusUnauthorized,
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, jsonRPC(path, strings.NewReader("{}")))
		if w.Code != want {
			t.Errorf("%s returned %d, want %d", path, w.Code, want)
		}
	}
	body := scrape(t, h, "Bearer scrape")
	for _, sample := range []string{
		`whistle_admission_capacity{pool="pull"} 32`,
		`whistle_admission_in_flight{pool="pull"} 32`,
		`whistle_admission_rejections_total{pool="pull"} 1`,
		`whistle_admission_rejections_total{pool="settlements"} 0`,
	} {
		if !strings.Contains(body, sample+"\n") {
			t.Errorf("missing %s", sample)
		}
	}
}

func TestDeliveryAdmissionPools(t *testing.T) {
	h := Handler(&broker.Broker{}, nil, nil)
	for _, tc := range []struct {
		path   string
		slots  int
		shared []string
	}{
		{pbconnect.WhistleServiceAckProcedure, 16, []string{pbconnect.WhistleServiceExtendLeaseProcedure}},
		{pbconnect.WhistleServiceDiscardProcedure, 8, []string{pbconnect.WhistleServiceSetPausedProcedure, pbconnect.WhistleServiceCancelScheduledProcedure}},
		{pbconnect.WhistleServicePublishProcedure, 32, []string{pbconnect.WhistleServiceLookupPublishProcedure, pbconnect.WhistleServiceGetSubscriptionProcedure}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			fillPool(t, h, tc.path, tc.slots)
			for _, path := range tc.shared {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, jsonRPC(path, strings.NewReader("{}")))
				if w.Code != http.StatusServiceUnavailable {
					t.Errorf("%s escaped its admission pool", path)
				}
			}
		})
	}
}

func scrape(t *testing.T, h http.Handler, auth ...string) string {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	r.Header["Authorization"] = auth
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("scrape returned %d", w.Code)
	}
	return w.Body.String()
}

func TestMetricsAccessAndMethodLabels(t *testing.T) {
	disabled := Handler(&broker.Broker{}, nil, metrics.New(""))
	w := httptest.NewRecorder()
	disabled.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("disabled scrape returned %d", w.Code)
	}
	const token = "scrape-credential"
	const auth = "Bearer " + token
	h := Handler(&broker.Broker{}, nil, metrics.New(token))
	for _, headers := range [][]string{nil, {"Bearer publisher"}, {"Basic " + token}, {auth, auth}} {
		r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		r.Header["Authorization"] = headers
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized || w.Body.Len() != 0 {
			t.Fatalf("invalid scrape returned %d with %d bytes", w.Code, w.Body.Len())
		}
	}
	service := pb.File_whistle_v1_whistle_proto.Services().ByName("WhistleService")
	for i := range service.Methods().Len() {
		path := "/" + string(service.FullName()) + "/" + string(service.Methods().Get(i).Name())
		h.ServeHTTP(httptest.NewRecorder(), jsonRPC(path, strings.NewReader("{}")))
	}
	h.ServeHTTP(httptest.NewRecorder(), jsonRPC("/whistle.v1.WhistleService/untrusted", strings.NewReader("{}")))
	r := jsonRPC(pbconnect.WhistleServicePublishProcedure, strings.NewReader(`{"message":{"topic":"untrusted","id":"untrusted","data":"eA=="}}`))
	r.Header.Set("Authorization", auth)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("scrape credential on Publish returned %d", w.Code)
	}
	body := scrape(t, h, auth)
	if strings.Contains(body, token) || strings.Contains(body, "untrusted") {
		t.Fatal("credential or user input in scrape")
	}
	for i := range service.Methods().Len() {
		name := service.Methods().Get(i).Name()
		if !strings.Contains(body, fmt.Sprintf(`whistle_rpc_requests_total{code="unauthenticated",method="%s"} 1`, name)) {
			t.Errorf("missing %s request count", name)
		}
	}
	if !strings.Contains(body, `whistle_rpc_requests_total{code="permission_denied",method="Publish"} 1`) ||
		!strings.Contains(body, `whistle_rpc_duration_seconds_count{method="Publish"} 2`) {
		t.Error("missing Publish samples")
	}
}
