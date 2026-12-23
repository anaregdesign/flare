package direct

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http/httptrace"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anaregdesign/camp/workerpool"
	"github.com/anaregdesign/hitch/sdk"
	wh "github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// This optional qualification runs on the nine-leader whistle.scale cluster.
// No admin credential is available to the consumer. The harness establishes
// the leader layout before starting the binary and checks it again afterwards.
func TestScaleLive(t *testing.T) {
	dir := os.Getenv("WHISTLE_SCALE_PKI")
	if dir == "" {
		t.Skip("requires disposable nine-leader fixture")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cert, err := tls.LoadX509KeyPair(dir+"/cert.pem", dir+"/key.pem")
	must(err)
	pem, err := os.ReadFile(dir + "/ca.pem")
	must(err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("invalid fixture CA")
	}
	policy, err := os.ReadFile(dir + "/policy.json")
	must(err)
	cfg := Config{Hitch: sdk.DirectConfig{Credentials: sdk.Credentials{RootCAs: roots, Certificate: cert}, SeedStores: []sdk.SeedStore{{StoreID: 1, Origin: "https://store-1:8443"}, {StoreID: 2, Origin: "https://store-2:8443"}, {StoreID: 3, Origin: "https://store-3:8443"}}}, Policy: policy, ConsumerID: "whistle-scale"}
	single := func(name string) Namespace {
		return Namespace{Name: name, Topics: []byte(`[{"name":"jobs","publish_client_uri":"spiffe://test/publisher","subscriptions":[{"name":"pull","redrive_topic":"retry-pull","pull_client_uri":"spiffe://test/receiver","operators":[{"name":"admin","client_uri":"spiffe://test/admin"}]}]}]`)}
	}
	for _, q := range []struct {
		scopes int
		name   string
	}{{2, "extra"}, {256, "medium"}, {8192, "scale"}, {8194, "scale"}} {
		modes := []bool{false, true}
		if q.scopes == 8194 {
			modes = []bool{true}
		}
		for _, shared := range modes {
			if os.Getenv("WHISTLE_SCALE_ONLY_LARGE") != "" && q.scopes < 8194 {
				continue
			}
			if fast := os.Getenv("WHISTLE_SCALE_FAST"); fast != "" && q.scopes == 8192 {
				continue
			}
			func() {
				cfg.Namespaces = []Namespace{single(q.name)}
				cfg.ConsumerID = fmt.Sprintf("scale-%d-%t", q.scopes, shared)
				if q.scopes == 8194 {
					cfg.Namespaces = append(cfg.Namespaces, single("extra"))
				}
				var calls, streams, watches atomic.Uint64
				trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { calls.Add(1) }, WroteHeaderField: func(k string, vs []string) {
					if k != ":path" || len(vs) != 1 {
						return
					}
					if strings.HasSuffix(vs[0], "/WatchAssignments") {
						watches.Add(1)
					}
					if strings.HasSuffix(vs[0], "/SubscribeMany") {
						streams.Add(1)
					}
				}}
				root := httptrace.WithClientTrace(t.Context(), trace)
				ctx, cancel := context.WithTimeout(root, 330*time.Second)
				defer cancel()
				var peak, threads atomic.Uint64
				stop := make(chan struct{})
				finished := make(chan struct{})
				runtime.GC()
				go func() {
					defer close(finished)
					ticker := time.NewTicker(25 * time.Millisecond)
					defer ticker.Stop()
					for {
						var mem runtime.MemStats
						runtime.ReadMemStats(&mem)
						peak.Store(max(mem.HeapAlloc, peak.Load()))
						threads.Store(max(uint64(runtime.NumGoroutine()), threads.Load()))
						select {
						case <-stop:
							return
						case <-ticker.C:
						}
					}
				}()
				defer func() { close(stop); <-finished }()
				start := time.Now()
				r, err := Open(ctx, cfg)
				must(err)
				defer r.Close()
				openTime, openRPC := time.Since(start), calls.Load()
				pub, err := r.NewClient("spiffe://test/publisher", q.name)
				must(err)
				pull, err := r.NewClient("spiffe://test/receiver", q.name)
				must(err)
				published, err := pub.Publish(ctx, &wh.Message{Topic: "jobs", Id: cfg.ConsumerID, Data: []byte("probe")})
				must(err)
				digest := sha256.Sum256([]byte("publication/" + published.PublicationId))
				partitions := min(4096, q.scopes/2)
				partition := binary.BigEndian.Uint32(digest[:4]) % uint32(partitions)
				ready := make(chan time.Time, 1)
				var count, frames, fenced, opens atomic.Int32
				seen := map[int]bool{}
				recv := r.receive
				r.receive = func(c context.Context, m []storage.Member) (storage.Receiver, error) {
					if len(m) != q.scopes {
						return nil, fmt.Errorf("unexpected allocation %d of %d", len(m), q.scopes)
					}
					stream, err := recv(c, m)
					if err != nil {
						return nil, err
					}
					opens.Add(1)
					return &countingReceiver{stream, seen, len(m), &count, &frames, &fenced, ready}, nil
				}
				limits := workerpool.DefaultLimits()
				limits.Workers, limits.Receivers = 1, 1
				pool, err := workerpool.New(limits)
				must(err)
				done := make(chan error, 1)
				if shared {
					must(r.RegisterWorkers(pool, limits.Workers))
					go func() { done <- pool.Run(ctx) }()
				} else {
					go func() { done <- r.RunWorkers(ctx) }()
				}
				var first, allReady time.Duration
				var readyRPC uint64
				for first == 0 {
					got, err := pull.Pull(ctx, "pull", wh.LaneNormal, partition, "probe")
					must(err)
					if got.Receipt == nil {
						continue
					}
					if got.Receipt.PublicationId != published.PublicationId || got.Delivery.Attempt != 1 {
						t.Fatal("unexpected replay")
					}
					_, err = pull.Ack(ctx, got.Receipt)
					must(err)
					first = time.Since(start)
					readyRPC = calls.Load()
					t.Logf("scopes=%d shared=%t registrations=%d first_confirmed=%v partition=%d", q.scopes, shared, q.scopes+len(cfg.Namespaces)+1, first, partition)
				}
				// For the paired timing trials, stop at first confirmed
				// delivery and native settlement. Separately require every
				// position on the 8,194-scope workload.
				if q.scopes == 8194 {
					select {
					case <-ctx.Done():
						t.Fatal("activation timeout", q.scopes, count.Load(), "frames", frames.Load(), "opens", opens.Load(), "fenced", fenced.Load(), "streams", streams.Load())
					case err := <-done:
						t.Fatal("premature stop", q.scopes, err)
					case at := <-ready:
						allReady = at.Sub(start)
					}
				}

				for {
					prog, err := pull.GetProgress(ctx, "pull", wh.LaneNormal, partition)
					must(err)
					if prog.HitchNext == prog.EndOffset && prog.HitchNext == prog.SettledNext && prog.EndOffset > 0 {
						break
					}
					time.Sleep(100 * time.Millisecond)
				}
				check := func() int {
					var positions []sdk.AssignmentPosition
					for _, ns := range cfg.Namespaces {
						count := partitions
						if ns.Name == "extra" {
							count = 1
						}
						for _, topic := range []string{"jobs", "retry-pull"} {
							for i := range count {
								positions = append(positions, sdk.AssignmentPosition{Keyspace: "whistle." + ns.Name, Subscription: sdk.Subscription{TopicID: topic, Group: "pull", Partition: uint32(i)}})
							}
						}
					}
					states, err := r.client.InspectMany(t.Context(), positions)
					must(err)
					if len(states) != q.scopes {
						t.Fatal("incomplete release inspection")
					}
					live := 0
					for _, state := range states {
						must(state.Err)
						if !state.Confirmed || state.State == nil {
							t.Fatal("unconfirmed inspection")
						}
						if state.State.LeaseActive {
							live++
						}
					}
					return live
				}
				if q.scopes == 8194 {
					active := check()
					t.Logf("all positions observed, active_in_batch=%d/%d frames=%d opens=%d fenced=%d", active, q.scopes, frames.Load(), opens.Load(), fenced.Load())
				}
				if q.scopes != 8194 {
					select {
					case at := <-ready:
						allReady = at.Sub(start)
					default:
					}
				}
				t.Logf("observed_by_shutdown=%d/%d", count.Load(), q.scopes)
				shutdown := time.Now()
				shutdownRPC := calls.Load()
				if shared {
					pool.Quiesce()
					must(<-done)
					drain, end := context.WithTimeout(root, 10*time.Second)
					err = r.ReleaseAssignments(drain)
					end()
				} else {
					cancel()
					err = <-done
				}
				t.Logf("scopes=%d shared=%t open=%v http=%d all_observed_or_zero=%v http_at_confirmation=%d subscription_starts=%d watch_starts=%d join_release=%v http=%d peak_heap_bytes=%d peak_goroutines=%d cleanup=%v", q.scopes, shared, openTime, openRPC, allReady, readyRPC, streams.Load(), watches.Load(), time.Since(shutdown), calls.Load()-shutdownRPC, peak.Load(), threads.Load(), err)
				// Timeout is an explicit handoff outcome. Ensure lease recovery,
				// including the old dedicated API which reports it via a warning.
				if err != nil && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
				remaining := check()
				if remaining > 0 {
					if shared && err == nil {
						t.Fatal("acknowledged release retained live leases")
					}
					if wait := time.Until(shutdown.Add(32 * time.Second)); wait > 0 {
						time.Sleep(wait)
					}
					if left := check(); left > 0 {
						t.Fatalf("leases failed to expire: %d", left)
					}
				}
				t.Logf("scopes=%d shared=%t live_at_exit=%d confirmed_inactive_after=%v", q.scopes, shared, remaining, time.Since(shutdown))
			}()
		}
	}
}

type countingReceiver struct {
	storage.Receiver
	seen                  map[int]bool
	total                 int
	count, frames, fenced *atomic.Int32
	ready                 chan time.Time
}

func (c *countingReceiver) Receive() (*storage.Delivery, error) {
	d, err := c.Receiver.Receive()
	if d != nil {
		c.frames.Add(1)
		if errors.Is(d.Err, storage.ErrAssignmentChanged) {
			c.fenced.Add(1)
		}
	}
	if d != nil && d.Err == nil && d.Epoch > 0 && !c.seen[d.Index] {
		c.seen[d.Index] = true
		c.count.Store(int32(len(c.seen)))
		if len(c.seen)%1024 == 0 || len(c.seen)+16 == c.total {
			fmt.Printf("observed %d/%d, frames=%d fenced=%d at %v\n", len(c.seen), c.total, c.frames.Load(), c.fenced.Load(), time.Now())
		}
		if len(c.seen) == c.total {
			select {
			case c.ready <- time.Now():
			default:
			}
		}
	}
	return d, err
}
