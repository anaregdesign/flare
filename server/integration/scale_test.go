package integration

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/camp/workerpool"
	"github.com/anaregdesign/hitch/sdk"
	wh "github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/sdks/go/direct"
	"github.com/anaregdesign/whistle/server/hosting"
)

// An external operator changes only the test Keyspace. The two Whistle
// runtimes have coordinator credentials and no administrator API.
func TestManagedHitch(t *testing.T) {
	if os.Getenv("WHISTLE_TEST_ROSTER") != "1" {
		t.Skip("requires isolated roster fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	await := func(action string, f func() bool) {
		t.Helper()
		until := time.Now().Add(18 * time.Second)
		for !f() {
			if ctx.Err() != nil || time.Now().After(until) {
				t.Fatal("timeout", action)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	client := func(dir string) sdk.DirectConfig {
		cert, err := tls.LoadX509KeyPair(dir+"/cert.pem", dir+"/key.pem")
		must(err)
		pem, err := os.ReadFile(dir + "/ca.pem")
		must(err)
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			t.Fatal("invalid Hitch CA")
		}
		return sdk.DirectConfig{Credentials: sdk.Credentials{RootCAs: roots, Certificate: cert}, SeedStores: []sdk.SeedStore{{StoreID: 1, Origin: "https://store-1:8443"}, {StoreID: 2, Origin: "https://store-2:8443"}, {StoreID: 3, Origin: "https://store-3:8443"}}}
	}
	admin, err := sdk.NewDirectMessagingAdmin(client("/admin"))
	must(err)
	defer admin.Close()
	var base *sdk.TopicMetadata
	await("voter election", func() bool { base, err = admin.TopicMetadata(ctx, "whistle.flint", "jobs"); return err == nil })
	const keyspace = "whistle.roster"
	const principal = "whistle-fixture"
	change := func(id string, n uint32, revision uint64) sdk.TopicMetadata {
		groups := map[string][]string{}
		for _, g := range []string{"pull", "push"} {
			if id == "jobs" || id == "extra" || id == "retry-"+g {
				groups[g] = []string{principal}
			}
		}
		input := sdk.TopicChange{OperationID: fmt.Sprintf("define-%s-%d", id, n), Definition: sdk.TopicMetadata{Keyspace: keyspace, TopicID: id, Partitions: n, Publishers: []string{principal}, Groups: groups, RetentionBytes: 8 << 20, RetainUntilAck: true, Revision: revision, Incarnation: base.Incarnation}}
		var next *sdk.TopicMetadata
		await("Topic "+id, func() bool {
			next, err = admin.ChangeTopic(ctx, input)
			if err != nil && connect.CodeOf(err) != connect.CodeUnavailable {
				t.Fatalf("change %s: %v", id, err)
			}
			return err == nil
		})
		return *next
	}
	defs := []sdk.TopicMetadata{change("jobs", 1, 0), change("retry-pull", 1, 0), change("retry-push", 1, 0)}
	token := rand.Text() + rand.Text()
	var lock sync.Mutex
	var attempts []uint32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d, e := wh.DecodePush(r.Body)
		if e != nil || r.Header.Get("Authorization") != "Bearer "+token || d.Namespace != "roster" || d.Subscription != "push" {
			t.Error("invalid Push", e)
			w.WriteHeader(400)
			return
		}
		lock.Lock()
		attempts = append(attempts, d.Attempt)
		lock.Unlock()
		if d.Attempt == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer endpoint.Close()
	topics := fmt.Sprintf(`[{"name":"jobs","publish_client_uri":"spiffe://whistle.test/publisher","subscriptions":[
 {"name":"pull","redrive_topic":"retry-pull","pull_client_uri":"spiffe://whistle.test/pull","operators":[{"name":"operator","client_uri":"spiffe://whistle.test/operator"}]},
 {"name":"push","redrive_topic":"retry-push","operators":[{"name":"operator","client_uri":"spiffe://whistle.test/operator"}],"push":{"endpoint":"%s","token_file":"push"},"retry":{"max_attempts":2,"initial_backoff":"3s"}}
 ]}]`, endpoint.URL)
	config := func(owner string) direct.Config {
		policy, e := json.Marshal(defs)
		must(e)
		return direct.Config{ConsumerID: owner, Hitch: client("/tls"), Policy: policy, ReadCredential: func(string) ([]byte, error) { return []byte(token), nil }, Namespaces: []direct.Namespace{{Name: "roster", Topics: []byte(topics)}}}
	}
	roster := func(owner string, revision uint64) {
		var workers []sdk.Worker
		if owner != "" {
			workers = []sdk.Worker{{Principal: principal, Consumer: owner}}
		}
		for _, d := range defs {
			for g := range d.Groups {
				pos := &sdk.ClusterTopicPartition{Keyspace: keyspace, TopicId: d.TopicID}
				info, e := admin.Inspect(ctx, pos, g)
				must(e)
				plan := sdk.RebalancePlan{Keyspace: keyspace, TopicID: d.TopicID, Group: g, ClusterIncarnation: base.Incarnation, RoutingRevision: d.Revision, Reason: "Whistle roster test", ExpectedRevisions: []uint64{info.Revision}, Revision: revision, Workers: workers}
				_, e = admin.Rebalance(ctx, plan)
				must(e)
			}
		}
	}
	owned := func(owner string) bool {
		for _, d := range defs {
			for g := range d.Groups {
				info, e := admin.Inspect(ctx, &sdk.ClusterTopicPartition{Keyspace: keyspace, TopicId: d.TopicID}, g)
				must(e)
				if info.LeaseActive != (owner != "") || (owner != "" && info.Owner != owner) {
					return false
				}
			}
		}
		return true
	}
	start := func(owner string) (*direct.Runtime, func()) {
		r, e := direct.Open(ctx, config(owner))
		must(e)
		limits := workerpool.DefaultLimits()
		limits.Workers, limits.Receivers = 1, 1
		p, e := workerpool.New(limits)
		must(e)
		must(r.RegisterWorkers(p, limits.Workers))
		done := make(chan error, 1)
		go func() { done <- p.Run(ctx) }()
		var once sync.Once
		closeRun := func() {
			once.Do(func() {
				p.Quiesce()
				must(<-done)
				must(r.ReleaseAssignments(ctx))
				must(r.Close())
			})
		}
		await("pool ready", p.Ready)
		return r, closeRun
	}
	roster("a", 1)
	a, stopA := start("a")
	defer stopA()
	b, stopB := start("b")
	defer stopB()
	await("a holds all four positions", func() bool { return owned("a") })
	// A different Topic revision cannot invalidate a live binding.
	change("extra", 1, 0)
	connect := func(r *direct.Runtime, role string) *wh.Client {
		c, e := r.NewClient("spiffe://whistle.test/"+role, "roster")
		must(e)
		return c
	}
	msg := &wh.Message{Topic: "jobs", Id: "handoff", Data: []byte("pending")}
	pub, e := connect(a, "publisher").Publish(ctx, msg)
	must(e)
	pull := connect(a, "pull")
	var held *wh.PullResponse
	await("held Pull", func() bool {
		held, err = pull.Pull(ctx, "pull", wh.LaneNormal, 0, "holder")
		must(err)
		return held.Receipt != nil
	})
	await("Push retry pending", func() bool { lock.Lock(); defer lock.Unlock(); return len(attempts) > 0 })
	roster("", 2)
	await("empty allocation", func() bool { return owned("") })
	roster("b", 3)
	await("b holds all four positions", func() bool { return owned("b") })
	stopA()
	if !owned("b") {
		t.Fatal("removed replica released replacement")
	}
	_, err = connect(b, "pull").Ack(ctx, held.Receipt)
	must(err)
	op := connect(b, "operator")
	await("both durable ACKs", func() bool {
		for _, g := range []string{"pull", "push"} {
			p, e := op.GetProgress(ctx, g, wh.LaneNormal, 0)
			must(e)
			if p.SettledNext != 1 || p.HitchNext != 1 {
				return false
			}
		}
		return true
	})
	stopB()
	lock.Lock()
	got := fmt.Sprint(attempts)
	lock.Unlock()
	if got != "[1 2]" {
		t.Fatal("Push replaced or duplicated", got)
	}
	if !owned("") {
		t.Fatal("unreleased assignment")
	}
	for i, d := range defs {
		defs[i] = change(d.TopicID, 2, d.Revision)
		if i == 0 {
			if mixed, e := direct.Open(ctx, config("mixed")); e == nil {
				mixed.Close()
				t.Fatal("mixed binding accepted")
			}
		}
	}
	final, e := direct.Open(ctx, config("expanded"))
	must(e)
	defer final.Close()
	saved, e := connect(final, "publisher").LookupPublish(ctx, msg.Topic, msg.Id)
	must(e)
	if saved.PublicationId != pub.PublicationId {
		t.Fatal("publication history lost")
	}
	_, err = connect(final, "pull").Ack(ctx, held.Receipt)
	must(err)
	for _, g := range []string{"pull", "push"} {
		for p := range uint32(2) {
			state, e := connect(final, "operator").GetProgress(ctx, g, wh.LaneNormal, p)
			must(e)
			if state.HitchNext != uint64(1-p) || state.HitchNext != state.SettledNext {
				t.Fatal("cursor lost", state)
			}
		}
	}
}

// TestScaleHitch validates every configured lane, including the last
// partition. It intentionally opens no Receiver in either server mode.
func TestScaleHitch(t *testing.T) {
	if os.Getenv("WHISTLE_TEST_SCALE") != "1" {
		t.Skip("requires isolated scale fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	var namespaces []direct.Namespace
	for i := range 33 {
		namespaces = append(namespaces, direct.Namespace{Name: fmt.Sprintf("space-%d", i), Topics: json.RawMessage(`[{"name":"jobs","publish_client_uri":"spiffe://whistle.test/publisher","subscriptions":[{"name":"pull","redrive_topic":"retry-pull","pull_client_uri":"spiffe://whistle.test/pull","operators":[{"name":"admin","client_uri":"spiffe://whistle.test/operator"}]}]}]`)})
	}
	data, err := json.Marshal(namespaces)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("WHISTLE_NAMESPACES", string(data))
	t.Setenv("WHISTLE_NAMESPACE_BUDGET", "33")
	t.Setenv("WHISTLE_SCOPE_BUDGET", "834")
	sc, err := hosting.LoadServer(os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	hc, err := hosting.Load(os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []hosting.Config{sc.Config, hc} {
		func() {
			rt, err := hosting.Open(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close()
			if !rt.StorageReady(ctx) || rt.Ready(ctx) {
				t.Fatal("unexpected worker activation")
			}
			checked := 0
			for i, ns := range namespaces {
				n := uint32(1)
				if i == 31 {
					n = 129
				} else if i == 32 {
					n = 257
				}
				c, e := rt.NewClient("spiffe://whistle.test/publisher", ns.Name)
				if e != nil {
					t.Fatal(e)
				}
				for _, lane := range []wh.Lane{wh.LaneNormal, wh.LaneRedrive} {
					for p := range n {
						state, e := c.GetProgress(ctx, "pull", lane, p)
						if e != nil || state.Partitions != n || state.Partition != p || state.Lane != lane || state.EndOffset != 0 {
							t.Fatalf("invalid progress for %s lane=%v partition=%d: %v %v", ns.Name, lane, p, e, state)
						}
						checked++
					}
				}
			}
			if checked != 834 {
				t.Fatal("truncated configuration", checked)
			}
		}()
	}
}
