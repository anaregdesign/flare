package integration

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/server/hosting"
)

// This test also runs from a disposable module with no access to internal
// packages. No fixture or environment is needed for failed startup.
func TestHostingConsumer(t *testing.T) {
	if _, err := hosting.Load(nil); err == nil {
		t.Fatal("accepted missing lookup")
	}
	if _, err := hosting.Open(t.Context(), hosting.Config{}); err == nil {
		t.Fatal("opened unconfigured runtime")
	}
	const missing = "WHISTLE_HITCH_SEEDS"
	_, err := hosting.Load(func(key string) (string, bool) {
		switch key {
		case "WHISTLE_LISTEN_ADDR", "WHISTLE_TLS_CERT_FILE", "WHISTLE_TLS_KEY_FILE":
			t.Fatal("read listener settings")
		}
		return "", false
	})
	if err == nil || !strings.Contains(err.Error(), missing) {
		t.Fatalf("missing product setting: %v", err)
	}
}

func (f *fixture) checkHostedRoutes() {
	t := f.t
	base := f.direct.server.URL
	service := pb.File_whistle_v1_whistle_proto.Services().ByName("WhistleService")
	if service.Methods().Len() != 16 {
		t.Fatal("expected 16 Whistle RPCs")
	}
	client := applicationClient(t, "")
	for i := range service.Methods().Len() {
		path := "/" + string(service.FullName()) + "/" + string(service.Methods().Get(i).Name())
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Connect-Protocol-Version", "1")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("route %s: %d", path, resp.StatusCode)
		}
	}
	for _, path := range []string{"/", "/readyz", "/livez", "/whistle.v1.WhistleService/Unknown"} {
		resp, err := client.Get(base + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("unexpected route %s: %d", path, resp.StatusCode)
		}
	}
	// The listener trusts both issuers. Only one may grant access to this product.
	foreign, err := sdk.NewClient(applicationClient(t, "foreign-publisher"), base, "flint")
	if err != nil {
		t.Fatal(err)
	}
	_, err = foreign.Publish(t.Context(), &sdk.Message{Topic: "jobs", Id: "foreign", Data: []byte("denied")})
	expectCode(t, err, connect.CodeUnauthenticated)
	_, err = f.publisher.LookupPublish(t.Context(), "jobs", "foreign")
	expectCode(t, err, connect.CodeNotFound)
	resp, err := applicationClient(t, "foreign-metrics").Get(base + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("foreign scrape: %d", resp.StatusCode)
	}
}

func (f *fixture) awaitPullSlots(want float64) {
	f.t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for {
		for _, m := range f.metrics()["whistle_rpc_admission_in_flight"].GetMetric() {
			if label(m, "pool") == "pull" && m.GetGauge().GetValue() == want {
				return
			}
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("did not observe %g occupied Pull slots", want)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// No redrive work is outstanding. Hold real long polls and verify the
// existing Ack and SetPaused commands still work through either entry point.
func (f *fixture) confirmUnderPressure(p *sdk.PullResponse) {
	t := f.t
	base := address
	if f.embedded {
		base = f.direct.server.URL
	}
	client := applicationClient(t, "pull")
	puller, err := sdk.NewClient(client, base, "flint")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for i := range 32 {
		wg.Go(func() {
			_, err := puller.Pull(ctx, "pull", sdk.LaneRedrive, 0, fmt.Sprintf("waiting-%d", i))
			if ctx.Err() == nil || err == nil {
				t.Errorf("long poll exited before cancellation: %v", err)
			}
		})
	}
	f.awaitPullSlots(32)
	resp, err := client.Post(base+pbconnect.WhistleServicePullProcedure, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("extra Pull: %d", resp.StatusCode)
	}
	// Replay the already committed operator action without changing the revision.
	resumed, err := f.operator.SetPaused(t.Context(), &sdk.SetPausedRequest{Subscription: "pull", ExpectedRevision: 1, OperationId: "resume"})
	if err != nil || resumed.Paused || resumed.Revision != 2 {
		t.Fatalf("operator under pressure: %v, %v", resumed, err)
	}
	f.confirm(p)
	cancel()
	wg.Wait()
	f.awaitPullSlots(0)
}

// Discard only a successful Publish response after the peer has committed.
// Count transport calls independently of broker deduplication.
type lostReply struct {
	http.RoundTripper
	requests atomic.Int32
}

func (l *lostReply) RoundTrip(req *http.Request) (*http.Response, error) {
	l.requests.Add(1)
	resp, err := l.RoundTripper.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	resp.Body.Close()
	return nil, io.ErrUnexpectedEOF
}

func (f *fixture) checkLostPublish() {
	t, ctx := f.t, f.t.Context()
	hc := applicationClient(t, "publisher")
	lost := &lostReply{RoundTripper: hc.Transport}
	client, err := sdk.NewClient(&http.Client{Transport: lost, Timeout: 10 * time.Second}, f.direct.server.URL, "flint")
	if err != nil {
		t.Fatal(err)
	}
	message := &sdk.Message{Topic: "jobs", Id: "lost-reply", Data: []byte("one"), NotBefore: time.Now().Add(time.Hour).UnixMilli()}
	if _, err := client.Publish(ctx, message); err == nil || lost.requests.Load() != 1 {
		t.Fatal("Publish reply delivered or retried", err)
	}
	saved, err := f.publisher.LookupPublish(ctx, message.Topic, message.Id)
	if err != nil || !saved.Duplicate {
		t.Fatal("failed to reconcile lost reply", err)
	}
	if _, err := f.publisher.CancelScheduled(ctx, saved.PublicationId); err != nil {
		t.Fatal(err)
	}
}

// Drain must interrupt the outstanding HTTP request before its 15-second
// long poll ends, independently of the host closing the listener.
func (f *fixture) checkDrain() {
	t := f.t
	client, err := sdk.NewClient(applicationClient(t, "pull"), f.direct.server.URL, "flint")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := client.Pull(t.Context(), "pull", sdk.LaneRedrive, 0, "draining"); done <- err }()
	f.awaitPullSlots(1)
	f.direct.runtime.Drain()
	select {
	case err := <-done:
		expectCode(t, err, connect.CodeCanceled)
	case <-time.After(5 * time.Second):
		t.Fatal("drain did not interrupt Pull")
	}
	if f.direct.runtime.Ready(t.Context()) {
		t.Fatal("runtime ready during drain")
	}
}
