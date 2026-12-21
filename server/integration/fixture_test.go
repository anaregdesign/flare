// Package integration exercises the Whistle binary with the public Go SDK
// against three fresh Hitch voters started by scripts/check-hitch.sh.
package integration

import (
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	sdk "github.com/anaregdesign/whistle/sdks/go"
)

const address = "https://127.0.0.1:8080"

type fixture struct {
	t                                             *testing.T
	env                                           []string
	cmd                                           *exec.Cmd
	done                                          chan error
	publisher, pull, reader, operator, restricted *sdk.Client

	mu       sync.Mutex
	pushed   map[string][]*sdk.Delivery
	pushTime map[string]time.Time
	scraper  *http.Client
	embedded bool
	split    bool
	direct   *embeddedHost
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, pushed: make(map[string][]*sdk.Delivery), pushTime: make(map[string]time.Time)}
	dir := t.TempDir()
	pushToken := rand.Text() + rand.Text()
	if err := os.WriteFile(filepath.Join(dir, "push"), []byte(pushToken), 0600); err != nil {
		t.Fatal(err)
	}
	client := func(role string) *sdk.Client {
		c, err := sdk.NewClient(applicationClient(t, role), address, "flint")
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	f.publisher, f.pull, f.reader = client("publisher"), client("pull"), client("reader")
	f.operator, f.restricted = client("operator"), client("restricted")
	f.scraper = applicationClient(t, "metrics")
	f.scraper.Timeout = 5 * time.Second
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "Bearer "+pushToken {
			t.Error("unexpected or unauthenticated Push request")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		d, err := sdk.DecodePush(r.Body)
		if err != nil || d.Namespace != "flint" || d.Subscription != "push" || d.Message.Topic != "jobs" {
			t.Errorf("invalid Push delivery: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.pushTime[d.Message.Id] = time.Now()
		f.pushed[d.Message.Id] = append(f.pushed[d.Message.Id], d)
		f.mu.Unlock()
		if d.Message.Id == "first" && d.Attempt == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(sub.Close)
	config := fmt.Sprintf(`[{
		"name":"jobs","publish_client_uri":"spiffe://whistle.test/publisher","subscriptions":[
			{"name":"pull","redrive_topic":"retry-pull","pull_client_uri":"spiffe://whistle.test/pull",
			 "history_client_uri":"spiffe://whistle.test/reader",
			 "operators":[{"name":"admin","client_uri":"spiffe://whistle.test/operator","read_payload":true,"discard":true},
			              {"name":"limited","client_uri":"spiffe://whistle.test/restricted"}]},
			{"name":"push","redrive_topic":"retry-push","operators":[{"name":"push-admin","client_uri":"spiffe://whistle.test/push-operator"}],"push":{"endpoint":"%[2]s","token_file":"%[1]s/push"}}
		]}]`, dir, sub.URL)
	registration := `[{"name":"flint","topics":` + config + `},
 {"name":"preview","topics":[{"name":"jobs","publish_client_uri":"spiffe://whistle.test/publisher","subscriptions":[
 {"name":"pull","redrive_topic":"retry-pull","pull_client_uri":"spiffe://whistle.test/pull",
 "operators":[{"name":"admin","client_uri":"spiffe://whistle.test/operator"}]}]}]}]`
	f.env = append(os.Environ(), "WHISTLE_NAMESPACES="+registration)
	t.Cleanup(f.stop)
	return f
}

func (f *fixture) pushes(id string) []*sdk.Delivery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*sdk.Delivery(nil), f.pushed[id]...)
}

func (f *fixture) start() {
	f.t.Helper()
	if f.embedded {
		f.startEmbedded()
		return
	}
	// The initial Inspect can fail until the three Stores elect a leader.
	deadline := time.Now().Add(time.Minute)
	probe := applicationClient(f.t, "")
	probe.Timeout = 3 * time.Second
	for time.Now().Before(deadline) {
		if f.cmd == nil {
			f.cmd = exec.Command("/whistle")
			f.cmd.Env = f.env
			f.cmd.Stdout, f.cmd.Stderr = os.Stdout, os.Stderr
			if err := f.cmd.Start(); err != nil {
				f.t.Fatal(err)
			}
			f.done = make(chan error, 1)
			go func() { f.done <- f.cmd.Wait() }()
		}
		select {
		case <-f.done:
			f.cmd = nil
			time.Sleep(time.Second)
			continue
		case <-time.After(200 * time.Millisecond):
		}
		res, err := probe.Get(address + "/readyz")
		if err == nil {
			res.Body.Close()
			if res.StatusCode == http.StatusNoContent {
				return
			}
		}
	}
	f.t.Fatal("Whistle did not become ready")
}

func (f *fixture) stop() {
	f.t.Helper()
	if f.embedded {
		f.stopEmbedded()
		return
	}
	if f.cmd == nil {
		return
	}
	_ = f.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-f.done:
		if err != nil {
			f.t.Errorf("Whistle exited with %v", err)
		}
	case <-time.After(15 * time.Second):
		_ = f.cmd.Process.Kill()
		<-f.done
		f.t.Error("Whistle shutdown timed out")
	}
	f.cmd = nil
}
