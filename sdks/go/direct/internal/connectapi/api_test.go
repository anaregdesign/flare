package connectapi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/metrics"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

const readerURI = "spiffe://test/metrics"

func verified(raw string) *tls.ConnectionState {
	u, err := url.Parse(raw)
	if err != nil {
		panic(err)
	}
	leaf := &x509.Certificate{URIs: []*url.URL{u}}
	return &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}}
}

func testHandler(b *broker.Broker, m *metrics.Metrics) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(New(map[string]*broker.Broker{"flint": b}, m).Handler())
	if m != nil {
		mux.Handle("GET /metrics", m)
	}
	return mux
}

func jsonRPC(path string, body io.Reader) *http.Request {
	r := httptest.NewRequest(http.MethodPost, path, body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Connect-Protocol-Version", "1")
	return r
}

func TestEveryRPCRequiresCredentials(t *testing.T) {
	h := testHandler(&broker.Broker{}, nil)
	service := pb.File_whistle_v1_whistle_proto.Services().ByName("WhistleService")
	for i := range service.Methods().Len() {
		path := "/" + string(service.FullName()) + "/" + string(service.Methods().Get(i).Name())
		for _, headers := range [][]string{nil, {"Basic secret"}, {"Bearer secret"}, {"Bearer "}, {"Bearer secret", "Bearer second"}} {
			r := jsonRPC(path, strings.NewReader("{}"))
			r.Header.Set("X-Client-URI", "spiffe://test/publisher")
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

func TestBoundIdentityPassedToBroker(t *testing.T) {
	req := connect.NewRequest(&pb.PublishRequest{Namespace: "flint", Message: &pb.Message{Id: "a"}})
	req.Header().Set("Authorization", "Bearer token")
	svc := New(map[string]*broker.Broker{"flint": {}}, nil)
	defer svc.Close()
	res, err := call(&api{service: svc, local: true, caller: "spiffe://test/publisher"}, pbconnect.WhistleServicePublishProcedure, t.Context(), req, func(_ *broker.Broker, _ context.Context, caller string, in *pb.PublishRequest) (*pb.PublishResponse, error) {
		if caller != "spiffe://test/publisher" || in.Message.Id != "a" {
			t.Fatal("unexpected broker arguments")
		}
		return &pb.PublishResponse{Id: in.Message.Id}, nil
	})
	if err != nil || res.Msg.Id != "a" {
		t.Fatalf("unexpected response %v, %v", res, err)
	}
	h := testHandler(&broker.Broker{}, nil)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.TLS = verified("spiffe://test/other")
		h.ServeHTTP(w, r)
	}))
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
	server := httptest.NewServer(testHandler(&broker.Broker{}, nil))
	defer server.Close()
	client := pbconnect.NewWhistleServiceClient(server.Client(), server.URL, connect.WithSendGzip())
	req := connect.NewRequest(&pb.PublishRequest{Namespace: "flint", Message: &pb.Message{Data: make([]byte, 512<<10)}})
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
func fillPool(t *testing.T, h http.Handler, path string, slots int) func() {
	t.Helper()
	entered := make(chan struct{}, slots)
	release := make(chan struct{})
	var workers sync.WaitGroup
	ctx, cancel := context.WithCancel(t.Context())
	releaseAll := sync.OnceFunc(func() { cancel(); close(release); workers.Wait() })
	t.Cleanup(releaseAll)
	for range slots {
		workers.Go(func() {
			r := jsonRPC(path, &pausedBody{started: entered, release: release, Reader: strings.NewReader("{}")})
			h.ServeHTTP(httptest.NewRecorder(), r.WithContext(ctx))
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
	return releaseAll
}

func TestPullPressurePreservesSettlementAndOperatorAdmission(t *testing.T) {
	h := testHandler(&broker.Broker{}, metrics.New([]string{readerURI}))
	release := fillPool(t, h, pbconnect.WhistleServicePullProcedure, 32)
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
	body := scrape(t, h)
	for _, sample := range []string{
		`whistle_rpc_admission_capacity{pool="pull"} 32`,
		`whistle_rpc_admission_in_flight{pool="pull"} 32`,
		`whistle_rpc_admission_rejections_total{pool="pull",reason="overloaded"} 1`,
		`whistle_rpc_admission_rejections_total{pool="settlements",reason="overloaded"} 0`,
	} {
		if !strings.Contains(body, sample+"\n") {
			t.Errorf("missing %s", sample)
		}
	}
	release()
	if !strings.Contains(scrape(t, h), `whistle_rpc_admission_in_flight{pool="pull"} 0`+"\n") {
		t.Fatal("canceled Pull slots still occupied")
	}
}

func TestHostingPools(t *testing.T) {
	data, err := os.ReadFile("testdata/hosting.tsv")
	if err != nil {
		t.Fatal(err)
	}
	paths := map[string]string{
		"pull": pbconnect.WhistleServicePullProcedure, "calls": pbconnect.WhistleServicePublishProcedure,
		"operations": pbconnect.WhistleServiceSetPausedProcedure, "settlements": pbconnect.WhistleServiceAckProcedure,
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 8 {
		t.Fatalf("admission cases: %d", len(lines))
	}
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) != 4 || fields[0] != "pool" || paths[fields[1]] == "" {
			t.Fatal(line)
		}
		h := testHandler(&broker.Broker{}, nil)
		n, err := strconv.Atoi(fields[2])
		if err != nil {
			t.Fatal(err)
		}
		path := paths[fields[1]]
		release := fillPool(t, h, path, n)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, jsonRPC(path, strings.NewReader("{}")))
		release()
		want := http.StatusServiceUnavailable
		if fields[3] == "true" {
			want = http.StatusUnauthorized
		}
		if w.Code != want {
			t.Fatalf("%s got %d", line, w.Code)
		}
	}
}

func TestDeliveryAdmissionPools(t *testing.T) {
	h := testHandler(&broker.Broker{}, nil)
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

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	r.TLS = verified(readerURI)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("scrape returned %d", w.Code)
	}
	return w.Body.String()
}

func TestMetricsAccessAndMethodLabels(t *testing.T) {
	disabled := testHandler(&broker.Broker{}, metrics.New(nil))
	w := httptest.NewRecorder()
	disabled.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("disabled scrape returned %d", w.Code)
	}
	h := testHandler(&broker.Broker{}, metrics.New([]string{"spiffe://test/other-reader", readerURI}))
	for _, tc := range []struct {
		uri    string
		status int
	}{
		{"", http.StatusUnauthorized},
		{"spiffe://test/publisher", http.StatusForbidden},
		{readerURI + "/other", http.StatusForbidden},
	} {
		r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		r.Header.Set("Authorization", "Bearer scrape-credential")
		r.Header.Set("X-Client-URI", readerURI)
		if tc.uri != "" {
			r.TLS = verified(tc.uri)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status || w.Body.Len() != 0 {
			t.Fatalf("invalid scrape returned %d with %d bytes", w.Code, w.Body.Len())
		}
	}
	service := pb.File_whistle_v1_whistle_proto.Services().ByName("WhistleService")
	for i := range service.Methods().Len() {
		path := "/" + string(service.FullName()) + "/" + string(service.Methods().Get(i).Name())
		h.ServeHTTP(httptest.NewRecorder(), jsonRPC(path, strings.NewReader("{}")))
	}
	h.ServeHTTP(httptest.NewRecorder(), jsonRPC("/whistle.v1.WhistleService/untrusted", strings.NewReader("{}")))
	r := jsonRPC(pbconnect.WhistleServicePublishProcedure, strings.NewReader(`{"namespace":"flint","message":{"topic":"untrusted","id":"untrusted","data":"eA=="}}`))
	r.TLS = verified(readerURI)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("scrape identity on Publish returned %d", w.Code)
	}
	body := scrape(t, h)
	if strings.Contains(body, readerURI) || strings.Contains(body, "untrusted") {
		t.Fatal("client URI or user input in scrape")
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

// Filling a pool through HTTP must also block the corresponding Direct
// operation. Switching entry points must not bypass admission controls.
func TestSharedAdmission(t *testing.T) {
	m := metrics.New([]string{readerURI})
	s := New(map[string]*broker.Broker{"flint": {}}, m)
	defer s.Close()
	path, h := s.Handler()
	if path != "/whistle.v1.WhistleService/" {
		t.Fatalf("unexpected path %q", path)
	}
	release := fillPool(t, h, pbconnect.WhistleServicePullProcedure, 32)
	c := s.Local("spiffe://test/receiver")
	req := connect.NewRequest(&pb.PullRequest{Namespace: "flint"})
	if _, err := c.Pull(t.Context(), req); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("Direct escaped Pull pool: %v", err)
	}
	// A full Pull pool cannot prevent validation of an ACK.
	if _, err := c.Ack(t.Context(), connect.NewRequest(&pb.AckRequest{})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("ACK lost reserved capacity: %v", err)
	}

	body := scrape(t, m)
	if !strings.Contains(body, `whistle_rpc_admission_rejections_total{pool="pull",reason="overloaded"} 1`+"\n") ||
		strings.Contains(body, "whistle_rpc_requests_total") || strings.Contains(body, "whistle_rpc_in_flight") || strings.Contains(body, "whistle_rpc_duration_seconds") {
		t.Fatal("Direct calls must share admission and stay outside the Connect handler metrics")
	}
	release()
	if _, err := c.Pull(t.Context(), req); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Direct did not regain Pull admission after cancellation: %v", err)
	}
}

// Pause after Connect decodes the request and before a result is returned.
// This makes both edges of the handler gauge observable without polling.
func TestHandlerInFlight(t *testing.T) {
	m := metrics.New([]string{readerURI})
	entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	pause := connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			close(entered)
			<-release
			return next(ctx, req)
		}
	})
	_, h := pbconnect.NewWhistleServiceHandler(pbconnect.UnimplementedWhistleServiceHandler{},
		connect.WithInterceptors(connect.UnaryInterceptorFunc(m.Intercept), pause))
	releaseHandler := sync.OnceFunc(func() { close(release) })
	defer releaseHandler()
	go func() {
		defer close(returned)
		h.ServeHTTP(httptest.NewRecorder(), jsonRPC(pbconnect.WhistleServicePublishProcedure, strings.NewReader("{}")))
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	active := scrape(t, m)
	if !strings.Contains(active, `whistle_rpc_in_flight{method="Publish"} 1`+"\n") || strings.Contains(active, "whistle_rpc_requests_total") {
		t.Error("active handler must contribute only to the gauge")
	}
	releaseHandler()
	<-returned
	done := scrape(t, m)
	if !strings.Contains(done, `whistle_rpc_in_flight{method="Publish"} 0`+"\n") ||
		!strings.Contains(done, `whistle_rpc_requests_total{code="unimplemented",method="Publish"} 1`+"\n") ||
		!strings.Contains(done, `whistle_rpc_duration_seconds_count{method="Publish"} 1`+"\n") {
		t.Error("completed handler must release the gauge and increment both completion samples")
	}
}

func TestMetricContract(t *testing.T) {
	h := testHandler(&broker.Broker{}, metrics.New([]string{readerURI}))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, jsonRPC(pbconnect.WhistleServicePublishProcedure, strings.NewReader("{}")))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("Publish returned %d", w.Code)
	}
	body := scrape(t, h)
	assertMetricContract(t, []byte(body))
	if strings.Contains(body, "whistle_admission_") {
		t.Error("legacy admission series in scrape")
	}
}
