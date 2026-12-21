//go:build leandiff

package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Reject the real guarded change by advancing the Subscription revision.
// A stale transaction reused after any conflict fails this check.
func rejectPushGuard(t *testing.T, f *fixture, c storage.Change) {
	t.Helper()
	key := flowKey("mail")
	rev, ok := c.Expected[key]
	current, err := f.db.Get(f.ctx, key)
	if !ok || err != nil || len(rev) == 0 || !bytes.Equal(rev, current.Revision) {
		t.Fatalf("missing or stale flow guard %x, revision %x, err %v", rev, current.Revision, err)
	}
	if err := f.db.Apply(f.ctx, storage.Change{
		Expected: map[string][]byte{key: rev},
		Writes:   map[string][]byte{key: current.Value},
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Apply(f.ctx, c); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("expected confirmed conflict, got %v", err)
	}
}

// The service clock is independent of virtual monotonic time. Rollback
// cases target the next decision tick after one 1 ms conflict backoff.
func pushTrace(t *testing.T, input string) string {
	var ttl, observed, before, tick int64
	var status, conflicts int
	var mode, result string
	if _, err := fmt.Sscan(input, &ttl, &status, &observed, &conflicts, &mode, &before, &tick); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		var f *fixture
		sends, applies := 0, 0
		f, _ = pushWorker(t, func() int {
			sends++
			f.db.now += observed
			return status
		})
		base := f.db.now
		if ttl != 0 {
			ttl += base
		}
		id := f.publishUntil("trace", ttl)
		frame := f.bind("mail", normal)
		r := f.b.routes["mail"]
		start := time.Now()
		claim, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", &frame)
		if err != nil || claim == nil {
			t.Fatal(input, err)
		}
		time.Sleep(time.Duration(before) * time.Millisecond)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		f.b.store = &pollStore{Store: f.db, apply: func(ctx context.Context, c storage.Change) error {
			applies++
			if applies > conflicts+1 {
				t.Fatalf("%s: repeated submission after a terminal outcome", input)
			}
			if applies <= conflicts {
				rejectPushGuard(t, f, c)
				if applies == conflicts {
					switch mode {
					case "cancel":
						cancel()
					case "deadline":
						f.db.now = claim.delivery.Deadline
					case "rollback":
						f.db.now = base - 1
						time.Sleep(time.Until(start.Add(time.Duration(tick-1) * time.Millisecond)))
					case "owner":
						tx := f.b.transaction(f.ctx)
						key := rowKey(id, "mail")
						x, err := read[lifecycle](tx, key)
						if err != nil || x == nil {
							t.Fatal(input, err)
						}
						x.Owner = hash([]byte("other invocation"))
						tx.put(key, x)
						if err := f.db.Apply(f.ctx, tx.change); err != nil {
							t.Fatal(input, err)
						}
					}
				}
				return storage.ErrConflict
			}
			if elapsed := time.Since(start).Milliseconds(); elapsed != tick {
				t.Fatalf("%s: final submission at tick %d, expected %d", input, elapsed, tick)
			}
			switch mode {
			case "unknown":
				return storage.ErrUnknown
			case "full":
				return storage.ErrFull
			case "lost":
				f.db.loseReply = true
			}
			err := f.db.Apply(ctx, c)
			if mode == "delayed" {
				time.Sleep(31 * time.Second)
			}
			return err
		}}
		h, err := f.b.send(ctx, r, claim)
		if sends != 1 || (h != nil) != (err == nil) {
			t.Fatalf("%s: sends=%d result=%v err=%v", input, sends, h, err)
		}
		var verdict string
		switch {
		case err == nil:
			verdict = "confirmed"
		case errors.Is(err, storage.ErrUnknown):
			verdict = "unknown"
		case errors.Is(err, storage.ErrFull):
			verdict = "full"
		case errors.Is(err, context.Canceled):
			verdict = "cancelled"
		case errors.Is(err, ErrStale):
			verdict = "stale"
		default:
			t.Fatalf("%s: %d submissions returned %v", input, applies, err)
		}
		// Reopen the same Store without running the independent expiry
		// timer. A lost reply may hide a durable close from the caller.
		f.restart()
		rows := f.history(id)
		x := rows[len(rows)-1]
		phase := map[pb.State]string{active: "active", acknowledged: "acked", waiting: "waiting"}[x.Outcome]
		c, err := cursorFor(f.b.transaction(f.ctx), f.b.routes["mail"].lane(normal, 1))
		if err != nil {
			t.Fatal(input, err)
		}
		reason := "none"
		if len(rows) > 1 {
			if x.HttpStatus != uint32(status) || x.DeliveryId != claim.delivery.DeliveryId || x.Attempt != 1 || x.FinishedAt < base+observed {
				t.Fatalf("%s: lost observed result or delivery identity: %v", input, x)
			}
			reason = map[pb.Reason]string{
				pb.Reason_REASON_UNSPECIFIED:       "ok",
				pb.Reason_REASON_HTTP_REJECTED:     "rejected",
				pb.Reason_REASON_TRANSPORT_UNKNOWN: "transport",
			}[x.ReasonCode]
		}
		result = fmt.Sprintf("%d %s %s %d %d %d %s", applies, verdict, phase, len(rows), c.Next, f.flow().InFlight, reason)
	})
	return result
}
