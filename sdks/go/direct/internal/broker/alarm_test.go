package broker

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

//go:embed testdata/maintenance.tsv
var maintenanceVectors string

func TestMaintenanceVectors(t *testing.T) {
	cases := strings.Split(strings.TrimSpace(maintenanceVectors), "\n")
	if len(cases) != 128 {
		t.Fatal(len(cases))
	}
	for _, row := range cases {
		var busy bool
		var a, b, want int64
		if _, err := fmt.Sscanf(row, "wait %t %d %d %d", &busy, &a, &b, &want); err != nil {
			t.Fatal(row, err)
		}
		alarm := maintenanceAlarm{}
		alarm.hint("lease", a)
		alarm.hint("lease", b)
		if got := maintenanceDelay(10000, alarm.next[0], recoveryDelay(busy)); got != time.Duration(want)*time.Millisecond {
			t.Fatalf("%s: got %v", row, got)
		}
	}
}

type maintenanceStore struct {
	storage.Store
	passes    atomic.Int32
	fail      bool
	afterScan func()
	scans     map[string]int
	order     []string
	badLimit  bool
}

func (s *maintenanceStore) Scan(ctx context.Context, prefix, after string, limit int) ([]storage.Record, error) {
	if s.scans != nil {
		s.scans[prefix]++
		s.order = append(s.order, prefix)
		s.badLimit = s.badLimit || limit != 32
	}
	if prefix == "schedule/" {
		s.passes.Add(1)
	}
	if prefix == "schedule/" && s.fail {
		s.fail = false
		return nil, errors.New("scan interrupted")
	}
	rows, err := s.Store.Scan(ctx, prefix, after, limit)
	if prefix == "schedule/" && s.afterScan != nil {
		run := s.afterScan
		s.afterScan = nil
		run()
	}
	return rows, err
}

func TestMaintenancePrefixReadBudget(t *testing.T) {
	for _, scheduled := range []bool{false, true} {
		t.Run(fmt.Sprint(scheduled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t)
				store := &maintenanceStore{Store: f.db, scans: map[string]int{}}
				f.b.now, f.b.store = wallMillis, store
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go f.b.runMaintenance(ctx)
				synctest.Wait()
				if scheduled {
					f.schedule("deadline", wallMillis()+250, 0)
					synctest.Wait()
					time.Sleep(249 * time.Millisecond)
					synctest.Wait()
					if f.db.publications() != 0 {
						t.Fatal("early scheduled publication")
					}
					time.Sleep(time.Millisecond)
					synctest.Wait()
					if f.db.publications() != 1 {
						t.Fatal("publication missing at equality")
					}
					for _, prefix := range maintenanceIndexes {
						want := 1
						if prefix == "schedule" {
							want++
						}
						if got := store.scans[prefix+"/"]; got != want {
							t.Errorf("%s scans=%d want=%d", prefix, got, want)
						}
					}
				} else {
					time.Sleep(30001 * time.Millisecond)
					synctest.Wait()
					total := 0
					for _, n := range store.scans {
						total += n
					}
					if total != 56 {
						t.Fatalf("idle Scans=%d want=56", total)
					}
					for pass := 0; pass < 7; pass++ {
						if got := store.order[pass*8]; got != maintenanceIndexes[pass%8]+"/" {
							t.Fatalf("equal-due rotation pass %d starts at %s", pass, got)
						}
					}
				}
				if store.badLimit {
					t.Fatal("maintenance scan exceeded its 32-row page")
				}
			})
		})
	}
}

func (m *memoryStore) publications() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.logs["jobs"])
}

func wallMillis() int64 { return time.Now().UnixMilli() }

func TestMaintenanceDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		store := &maintenanceStore{Store: f.db}
		f.b.now, f.b.store = wallMillis, store
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go f.b.runMaintenance(ctx)
		synctest.Wait()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if store.passes.Load() != 1 {
			t.Fatalf("idle polling, %d passes", store.passes.Load())
		}
		start := wallMillis()
		f.schedule("late", start+800, 0)
		f.schedule("early", start+250, 0)
		synctest.Wait()
		if store.passes.Load() != 1 {
			t.Fatal("scanned instead of arming a future deadline")
		}
		time.Sleep(249 * time.Millisecond)
		synctest.Wait()
		if f.db.publications() != 0 {
			t.Fatal("early release")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if f.db.publications() != 1 || store.passes.Load() != 2 {
			t.Fatal("earliest local write did not advance the timer")
		}
		// An early wake must recheck KV, then wait for the remaining deadline.
		f.b.alarm.hint("schedule", wallMillis())
		synctest.Wait()
		if f.db.publications() != 1 || store.passes.Load() != 3 {
			t.Fatal("trusted a stale hint")
		}
		time.Sleep(550 * time.Millisecond)
		synctest.Wait()
		if f.db.publications() != 2 {
			t.Fatal("lost the later durable deadline")
		}
	})
}

func TestMaintenanceRecovery(t *testing.T) {
	for _, mode := range []string{"restart", "during-scan", "remote", "unknown", "failed-scan"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t)
				f.b.now = wallMillis
				first := wallMillis() + 50
				wait := 50 * time.Millisecond
				store := &maintenanceStore{Store: f.db}
				switch mode {
				case "restart", "failed-scan":
					f.schedule("pending", first, 0)
					f.restart()
					f.b.now = wallMillis
					if mode == "failed-scan" {
						store.fail = true
						wait = time.Second
					}
				case "during-scan":
					store.afterScan = func() { f.schedule("pending", first, 0) }
				case "remote", "unknown":
					wait = 5 * time.Second
				}
				worker := f.b
				worker.store = store
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go worker.runMaintenance(ctx)
				synctest.Wait()
				switch mode {
				case "remote":
					f.restart()
					f.b.now = wallMillis
					f.schedule("pending", first, 0)
				case "unknown":
					f.db.loseReply = true
					req := message("pending")
					req.Message.NotBefore = first
					if _, err := f.b.Publish(ctx, "publisher", req); !errors.Is(err, storage.ErrUnknown) {
						t.Fatalf("want unknown, got %v", err)
					}
				}
				if wait == 5*time.Second {
					// Far-future hints may arrive while another replica has
					// due work. They must never extend the recovery budget.
					time.Sleep(2 * time.Second)
					worker.alarm.hint("schedule", wallMillis()+20000)
					synctest.Wait()
					wait -= 2 * time.Second
				}
				time.Sleep(wait - time.Millisecond)
				synctest.Wait()
				if f.db.publications() != 0 || store.passes.Load() != 1 {
					t.Fatalf("unexpected earlier pass %d", store.passes.Load())
				}
				time.Sleep(time.Millisecond)
				synctest.Wait()
				if f.db.publications() != 1 || store.passes.Load() != 2 {
					t.Fatalf("missing recovery, %d passes", store.passes.Load())
				}
				cancel()
				synctest.Wait()
				time.Sleep(6 * time.Second)
				if store.passes.Load() != 2 {
					t.Fatal("continued after cancellation")
				}
			})
		})
	}
}

func TestMaintenanceRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		b := f.b
		var wall atomic.Int64
		wall.Store(10000)
		b.now = wall.Load
		// Exercise the same scheduler cutoff with a later hint after rollback.
		store := &maintenanceStore{Store: f.db}
		b.store = store
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go b.runMaintenance(ctx)
		synctest.Wait()
		b.alarm.hint("schedule", 10250)
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		wall.Store(9000)
		b.alarm.hint("schedule", 10100)
		synctest.Wait()
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		if store.passes.Load() != 2 {
			t.Fatal("clock rollback postponed wake")
		}
	})
}
