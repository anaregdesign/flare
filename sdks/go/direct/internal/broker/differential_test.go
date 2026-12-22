//go:build leandiff

package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Run scripts/check-differential.sh to generate the reference traces
// with the pinned Lean toolchain. The Store is in memory. All reservation,
// settlement, recovery and query calls use production Broker code.
func TestLeanSettlement(t *testing.T) {
	data, err := os.ReadFile(os.Getenv("WHISTLE_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	widths := map[string]int{"settle": 5, "gate": 3, "page": 2, "poll": 2, "push": 7, "continue": 1}
	counts := map[string]int{}
	seen := map[string]bool{}
	for i, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || widths[fields[0]] == 0 || len(fields) <= widths[fields[0]]+1 {
			t.Fatalf("invalid Lean trace on line %d: %q", i+1, line)
		}
		n := widths[fields[0]] + 1
		key, want := strings.Join(fields[:n], " "), strings.Join(fields[n:], " ")
		if seen[key] {
			t.Fatalf("duplicate trace: %s", key)
		}
		seen[key] = true
		counts[fields[0]]++
		input := strings.Join(fields[1:n], " ")
		var got string
		switch fields[0] {
		case "settle":
			got = settlementTrace(t, input)
		case "gate":
			got = gateTrace(t, input)
		case "page":
			got = historyTrace(t, input)
		case "continue":
			got = continueTrace(t, input)
		case "push":
			got = pushTrace(t, input)
		case "poll":
			got = pollTrace(t, input)
		}
		if got != want {
			t.Fatalf("%s: Go %q, Lean %q", key, got, want)
		}
	}
	for kind, want := range map[string]int{"settle": 3360, "gate": 48, "page": 12, "poll": 8, "push": 276, "continue": 220} {
		if counts[kind] != want {
			t.Fatalf("%s: checked %d, expected %d", kind, counts[kind], want)
		}
	}
	t.Logf("matched %d distinct traces: %v", len(seen), counts)
}

// op selects ACK, NACK, silence, or ACK/NACK with a lost committed reply.
func settlementTrace(t *testing.T, input string) string {
	var ttl, age, target, op, budget int64
	if _, err := fmt.Sscan(input, &ttl, &age, &target, &op, &budget); err != nil {
		t.Fatal(err)
	}
	f := policyFixture(t, func(s *Subscription) { s.Retry = DefaultRetryPolicy(); s.Retry.MaxAttempts = uint32(budget) })
	f.db.now = 100000
	if ttl > 0 {
		ttl += f.db.now
	}
	id := f.publishUntil("trace", ttl)
	f.bind("mail", normal)
	p := f.pull("mail", normal)
	deadline := p.Delivery.Deadline
	if target > 0 {
		_, err := f.b.ExtendLease(f.ctx, "mail-worker", &pb.ExtendLeaseRequest{Receipt: p.Receipt, Deadline: 100000 + target})
		var want error
		if target > 300000 || ttl != 0 && 100000+target > ttl {
			want = ErrInvalid
		}
		if !errors.Is(err, want) {
			t.Fatalf("ExtendLease returned %v, want %v", err, want)
		}
		row, e := f.b.visible(f.ctx, id, "mail")
		if e != nil {
			t.Fatal(e)
		}
		deadline = row.Deadline
	}
	f.db.now += age
	if op != 2 {
		f.db.loseReply = op >= 3 && f.db.now < deadline

		call := func() error {
			if op == 0 || op == 3 {
				_, v := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Receipt: p.Receipt})
				return v
			}
			_, v := f.b.Nack(f.ctx, "mail-worker", &pb.NackRequest{Receipt: p.Receipt, ReasonCode: pb.Reason_REASON_RETRY_REQUESTED})
			return v
		}
		lost := f.db.loseReply
		e := call()
		if lost {
			if !errors.Is(e, storage.ErrUnknown) {
				t.Fatalf("lost reply returned %v", e)
			}
			f.restart()
			e = call()
		}
		var want error
		if f.db.now >= deadline {
			want = ErrStale
		}
		if !errors.Is(e, want) {
			t.Fatalf("settlement returned %v, want %v", e, want)
		}
	}
	f.restart()
	f.b.sweep(f.ctx)
	x, e := f.b.visible(f.ctx, id, "mail")
	if e != nil {
		t.Fatal(e)
	}
	c, e := cursorFor(f.b.transaction(f.ctx), f.b.routes["mail"].lane(normal, 1))
	if e != nil {
		t.Fatal(e)
	}
	phase := map[pb.State]string{active: "active", acknowledged: "acked", waiting: "waiting", ttlExpired: "elapsed", held: "held"}[x.State]
	if phase == "" {
		t.Fatal(x.State)
	}
	return fmt.Sprintf("%d %s %d %d %d", deadline, phase, x.Due, c.Next, f.flow().InFlight)
}

func gateTrace(t *testing.T, input string) string {
	var ttl, shared int64
	var paused bool
	if _, err := fmt.Sscan(input, &ttl, &shared, &paused); err != nil {
		t.Fatal(err)
	}
	f, x, _ := retryAfterRollback(t, ttl, shared, paused)
	c, err := cursorFor(f.b.transaction(f.ctx), f.b.routes["mail"].lane(normal, 1))
	if err != nil {
		t.Fatal(err)
	}
	state := map[pb.State]string{ttlExpired: "elapsed", waiting: "waiting"}[x.State]
	return fmt.Sprintf("%s %d %d %d", state, x.Attempt, c.Next, f.flow().InFlight)
}

func historyTrace(t *testing.T, input string) string {
	var observed int64
	var count int
	if _, err := fmt.Sscan(input, &observed, &count); err != nil {
		t.Fatal(err)
	}
	f := newFixture(t)
	id := f.publish("history").PublicationId
	f.bind("mail", normal)
	f.db.now = f.failPull(f.pull("mail", normal))
	f.ack(f.pull("mail", normal).Receipt)
	req := &pb.ListDeliveryHistoryRequest{PublicationId: id, Subscription: "mail", PageSize: 1}
	first, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
	if err != nil || first.GetNextPageToken() == "" {
		t.Fatal(first, err)
	}
	req.PageToken, req.PageSize = first.NextPageToken, 2
	gc := f.b
	f.restart()
	f.db.now += retention - 1
	f.b.now = func() int64 {
		sample := observed
		observed = 99
		return f.db.now + sample - 99
	}
	f.b.store = &purgeOnScan{Store: f.db, after: count, run: func() { f.db.now++; gc.sweep(f.ctx) }}
	page, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req)
	if errors.Is(err, ErrStale) && page == nil {
		f.restart()
		if _, e := f.b.ListDeliveryHistory(f.ctx, "mail-reader", req); !errors.Is(e, ErrStale) {
			t.Fatalf("stale continuation revived: %v", e)
		}
		return "stale"
	}
	if err != nil || len(page.Records) == 0 {
		t.Fatal(page, err)
	}
	n := len(page.Records)
	return fmt.Sprintf("%d %d %t", n, page.Records[n-1].Revision, page.NextPageToken != "")
}

func pollTrace(t *testing.T, input string) string {
	var elapsed int64
	var conflict bool
	if _, err := fmt.Sscan(input, &elapsed, &conflict); err != nil {
		t.Fatal(err)
	}
	var result string
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.publish("poll")
		f.bind("mail", normal)
		calls := 0
		f.b.store = &pollStore{Store: f.db, ignoreCancel: true, readDelay: time.Duration(elapsed) * time.Millisecond,
			apply: func(ctx context.Context, c storage.Change) error {
				calls++
				if calls == 1 && conflict {
					return storage.ErrConflict
				}
				return f.db.Apply(ctx, c)
			},
		}
		r, err := f.b.Pull(f.ctx, "mail-worker", &pb.PullRequest{Subscription: "mail", Lane: normal, Partition: 1, Consumer: "poll"})
		if err != nil {
			t.Fatal(err)
		}
		result = fmt.Sprintf("%d %t", calls, r.Delivery != nil)
	})
	return result
}
