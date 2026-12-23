package broker

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/camp/workerpool"
)

func TestPushOneWorkerTimeoutProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, scope := pushWorker(t, func() int {
			t.Fatal("unexpected sender")
			return 0
		})
		f.publish("timeout")
		frame := f.bind("mail", normal)
		var entered, peer atomic.Bool
		r := f.b.routes["mail"]
		r.pushTimeout = 10 * time.Millisecond
		r.push = contextWorkerSender(func(ctx context.Context) (int, error) {
			entered.Store(true)
			<-ctx.Done()
			return 0, ctx.Err()
		})
		f.b.routes["mail"] = r
		limits := workerpool.DefaultLimits()
		limits.Workers, limits.Queue = 1, 1
		pool, err := workerpool.New(limits)
		if err != nil {
			t.Fatal(err)
		}
		permits := NewPushPermits(1)
		if err := f.b.Register(pool, pool.Register, permits, false); err != nil {
			t.Fatal(err)
		}
		for _, a := range f.b.assignments {
			if a.scope == scope {
				a.head.Store(&transportHead{frame: frame})
			}
		}
		if err := pool.Register(workerpool.Task{ID: "timeout-peer", Cost: workerpool.Cost{Workers: 1}, Step: func(context.Context) workerpool.Result {
			if entered.Load() {
				peer.Store(true)
			}
			return workerpool.Result{}
		}}); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- pool.Run(t.Context()) }()
		synctest.Wait()
		if !entered.Load() {
			t.Fatal("Push did not enter")
		}
		if err := pool.Wake("timeout-peer"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(9 * time.Millisecond)
		synctest.Wait()
		if peer.Load() {
			t.Fatal("one Worker ran concurrently")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if !peer.Load() || permits.used != 0 {
			t.Fatal("timeout did not restore sequential progress")
		}
		pool.Quiesce()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
