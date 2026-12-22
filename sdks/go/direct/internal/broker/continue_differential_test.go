//go:build leandiff

package broker

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/push"
)

// Use real HTTP parsing, then reopen against the same Store after each
// decision. Every reservation must use the last durable offer.
func continueTrace(t *testing.T, input string) string {
	type response struct {
		status     int
		fields     []string
		checkpoint uint64
	}
	replies := make(chan response, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var res response
		select {
		case res = <-replies:
		default:
			t.Error("duplicate Push")
			w.WriteHeader(500)
			return
		}
		n, err := sdk.PushProgress(r.Header)
		if err != nil || n != res.checkpoint {
			t.Errorf("offer %d want %d err %v", n, res.checkpoint, err)
		}
		if _, err := sdk.DecodePush(r.Body); err != nil {
			t.Error(err)
		}
		for _, v := range res.fields {
			w.Header().Add("whistle-continue", v)
		}
		w.WriteHeader(res.status)
	}))
	defer server.Close()
	sender, err := push.New(server.URL, "", "")
	if err != nil {
		t.Fatal(err)
	}
	f := continueFixture(t, sender, 33)
	f.db.now = 1000
	id := f.publishUntil("chain", 90000)
	frame := f.bind("mail", normal)
	var states []string
	var checkpoint uint64
	for _, step := range strings.Split(input, ";") {
		code, fields, ok := strings.Cut(step, "/")
		status, err := strconv.Atoi(code)
		if !ok || err != nil {
			t.Fatal(input)
		}
		reply := response{status: status, checkpoint: checkpoint}
		if fields != "" {
			reply.fields = strings.Split(fields, "|")
		}
		replies <- reply
		r := f.b.routes["mail"]
		res, _, err := f.b.reserve(f.ctx, r, normal, 1, "native", &frame)
		if err != nil || res == nil {
			t.Fatalf("reserve %s: %v", input, err)
		}
		if _, err := f.b.send(f.ctx, r, res); err != nil {
			t.Fatal(err)
		}
		f.restart()
		x, err := f.b.visible(f.ctx, id, "mail")
		if err != nil || x.TTL != 90000 || f.flow().InFlight != 0 || len(replies) != 0 {
			t.Fatalf("lost decision for %s: %v", input, err)
		}
		saved, err := read[pb.HistoryRecord](f.b.transaction(f.ctx), historyPrefix(id, "mail")+"h/"+serial(x.Revision))
		if err != nil || saved == nil || saved.HttpStatus != uint32(status) || saved.Checkpoint != x.Checkpoint {
			t.Fatalf("history for %s: %v", input, err)
		}
		cursor, err := cursorFor(f.b.transaction(f.ctx), r.lane(normal, 1))
		if err != nil || saved.SettledNext != cursor.Next {
			t.Fatal(err)
		}
		outcome := map[pb.State]string{pb.State_STATE_CONTINUED: "continue", waiting: "retry", acknowledged: "ack", held: "held"}[saved.Outcome]
		states = append(states, fmt.Sprintf("%s/%d/%d/%d/%d/%d/%d", outcome, x.Attempt, x.Checkpoint, x.Continued, x.Failures, x.Due, cursor.Next))
		checkpoint = x.Checkpoint
		f.db.now = max(f.db.now, x.Due)
	}
	return strings.Join(states, ";")
}
