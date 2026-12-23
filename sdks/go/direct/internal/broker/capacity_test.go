package broker

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/anaregdesign/camp/workerpool"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

func TestSharedConcurrentBytes(t *testing.T) {
	for _, bytes := range []int64{32 << 20, 34<<20 - 1, 34 << 20} {
		t.Run(fmt.Sprint(bytes), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				limits := workerpool.DefaultLimits()
				limits.Workers, limits.Receivers, limits.Bytes = 2, 2, bytes
				pool, err := workerpool.New(limits)
				if err != nil {
					t.Fatal(err)
				}

				for i := 0; i < 2; i++ {
					if err := pool.Register(workerpool.Task{ID: fmt.Sprint("receiver", i), Cost: workerpool.Cost{Receivers: 1, Bytes: 8 << 20}, Step: func(context.Context) workerpool.Result {
						<-pool.Quiescing()
						return workerpool.Result{}
					}}); err != nil {
						t.Fatal(err)
					}
				}
				entered, release := make(chan struct{}), make(chan struct{})
				if err := pool.Register(workerpool.Task{ID: "push", Cost: workerpool.Cost{Workers: 1, Bytes: 2 << 20}, Step: func(context.Context) workerpool.Result {
					close(entered)
					<-release
					return workerpool.Result{}
				}}); err != nil {
					t.Fatal(err)
				}
				var demand atomic.Bool
				var ran atomic.Int32
				if err := pool.Register(workerpool.Task{ID: "index", Cost: workerpool.Cost{Workers: 1, Bytes: 16 << 20}, Step: func(context.Context) workerpool.Result {
					if demand.Load() {
						ran.Add(1)
					}
					return workerpool.Result{}
				}}); err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- pool.Run(t.Context()) }()
				<-entered
				synctest.Wait()
				demand.Store(true)
				if err := pool.Wake("index"); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				want := int32(0)
				if bytes == 34<<20 {
					want = 1
				}
				if ran.Load() != want {
					t.Errorf("bytes=%d index runs=%d want=%d", bytes, ran.Load(), want)
				}
				close(release)
				synctest.Wait()
				if ran.Load() != 1 {
					t.Error("capacity release did not admit index")
				}
				pool.Quiesce()
				if err := <-done; err != nil || pool.Stats().Used != (workerpool.Cost{}) {
					t.Fatal("reservations not returned after join", pool.Stats(), err)
				}
			})
		})
	}
}

func TestSharedRegistrationFit(t *testing.T) {
	for _, namespaces := range []int{1, 10} {
		base, err := workerpool.New(workerpool.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		var tasks []workerpool.Task
		collect := func(task workerpool.Task) error { tasks = append(tasks, task); return nil }
		brokers := map[string]*Broker{}
		for i := range namespaces {
			f := newFixture(t)
			f.b.namespace = fmt.Sprint("n", i)
			brokers[f.b.namespace] = f.b
			if err := f.b.Register(base, collect, NewPushPermits(1), false); err != nil {
				t.Fatal(err)
			}
		}
		if err := RegisterReceiver(base, brokers, func(context.Context, []storage.Member) (storage.Receiver, error) {
			t.Fatal("receiver opened before Run")
			return nil, nil
		}, collect); err != nil {
			t.Fatal(err)
		}
		receiver, ordinary := tasks[len(tasks)-1], tasks[:len(tasks)-1]
		if receiver.Cost.Receivers != 1 || receiver.Cost.Bytes != 8<<20 {
			t.Fatal("Namespace count changed receiver reservation", receiver.Cost)
		}
		for _, reverse := range []bool{false, true} {
			for position := 0; position <= len(ordinary); position++ {
				for _, shortage := range []string{"none", "byte", "receiver"} {
					limits := workerpool.DefaultLimits()
					limits.Workers, limits.Receivers, limits.Bytes = 1, 1, 10<<20
					if shortage == "byte" {
						limits.Bytes--
					}
					if shortage == "receiver" {
						limits.Receivers--
					}
					pool, err := workerpool.New(limits)
					if err != nil {
						t.Fatal(err)
					}
					for i := 0; i <= len(ordinary) && err == nil; i++ {
						if i == position {
							err = pool.Register(receiver)
						}
						if i < len(ordinary) && err == nil {
							index := i
							if reverse {
								index = len(ordinary) - i - 1
							}
							err = pool.Register(ordinary[index])
						}
					}
					if (err == nil) != (shortage == "none") {
						t.Fatalf("namespaces=%d reverse=%t receiver-position=%d shortage=%s err=%v", namespaces, reverse, position, shortage, err)
					}
				}
			}
		}
	}
}
