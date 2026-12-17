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
	pb "github.com/anaregdesign/flare/pb/flare/v1"
	pbconnect "github.com/anaregdesign/flare/pb/flare/v1/flarev1connect"
	"github.com/anaregdesign/flare/server/internal/broker"
	"github.com/anaregdesign/flare/server/internal/storage"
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
	})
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
	h := Handler(&broker.Broker{}, nil)
	service := pb.File_flare_v1_flare_proto.Services().ByName("FlareService")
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
	server := httptest.NewServer(Handler(&broker.Broker{}, nil))
	defer server.Close()
	client := pbconnect.NewFlareServiceClient(server.Client(), server.URL)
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
	server := httptest.NewServer(Handler(&broker.Broker{}, nil))
	defer server.Close()
	client := pbconnect.NewFlareServiceClient(server.Client(), server.URL, connect.WithSendGzip())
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

// Keep every Pull slot busy while checking admission for the other pools.
// Stop before invoking a broker so concurrency is deterministic.
func TestPullPressurePreservesSettlementAndOperatorAdmission(t *testing.T) {
	h := Handler(&broker.Broker{}, nil)
	const polls = 32
	entered := make(chan struct{}, polls)
	release := make(chan struct{})
	var workers sync.WaitGroup
	defer func() { close(release); workers.Wait() }()
	for range polls {
		workers.Go(func() {
			r := jsonRPC(pbconnect.FlareServicePullProcedure, &pausedBody{started: entered, release: release, Reader: strings.NewReader("{}")})
			h.ServeHTTP(httptest.NewRecorder(), r)
		})
	}
	timeout := time.After(5 * time.Second)
	for range polls {
		select {
		case <-entered:
		case <-timeout:
			t.Fatal("Pull requests did not fill their admission pool")
		}
	}
	for path, want := range map[string]int{
		pbconnect.FlareServicePullProcedure:    http.StatusServiceUnavailable,
		pbconnect.FlareServicePublishProcedure: http.StatusUnauthorized,
		pbconnect.FlareServiceAckProcedure:     http.StatusUnauthorized,
		pbconnect.FlareServiceNackProcedure:    http.StatusUnauthorized,
		pbconnect.FlareServiceRedriveProcedure: http.StatusUnauthorized,
		pbconnect.FlareServiceDiscardProcedure: http.StatusUnauthorized,
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, jsonRPC(path, strings.NewReader("{}")))
		if w.Code != want {
			t.Errorf("%s returned %d, want %d", path, w.Code, want)
		}
	}
}
