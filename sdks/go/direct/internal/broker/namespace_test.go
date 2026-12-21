package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

func TestNamespaceHistory(t *testing.T) {
	raw, err := os.ReadFile("testdata/history.tsv")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) != 40 {
		t.Fatalf("incomplete corpus: %d", len(lines))
	}
	for _, line := range lines {
		v := strings.Fields(line)
		f := newFixture(t)
		switch v[0] {
		case "open":
			prior := f.b.meta
			if v[1] == "false" {
				delete(f.db.rows, "manifest")
			}
			if v[2] == "false" {
				f.db.rows["partial"] = storage.Record{Key: "partial", Revision: []byte{1}, Value: []byte("1")}
			}
			if v[3] == "false" {
				f.db.incarnation = "other"
			}
			scope := f.b.routes["mail"].lane(normal, 1)
			if v[4] == "1" {
				f.db.next[scope] = 1
			}
			if v[5] == "1" {
				data, _ := json.Marshal(cursor{Next: 1})
				f.db.rows[laneKey(scope)] = storage.Record{Key: laneKey(scope), Revision: []byte{1}, Value: data}
			}
			b, err := New(f.ctx, f.db, "flint", f.topics)
			if (err == nil) != (v[6] == "true") {
				t.Fatalf("%s: %v", line, err)
			}
			if err == nil && (b.meta.Namespace == prior.Namespace) != (v[1] == "true") {
				t.Fatal("incorrect history", line)
			}
		case "settle":
			f.publish("same")
			f.bind("mail", normal)
			receipt := proto.CloneOf(f.pull("mail", normal).Receipt)
			if v[1] == "false" {
				receipt.Namespace = "other"
			}
			if v[2] == "false" {
				receipt.PublicationId = "other-history"
			}
			if v[3] == "false" {
				f.db.fail = storage.ErrFull
			}
			_, err := f.b.Ack(f.ctx, "mail-worker", &pb.AckRequest{Namespace: "flint", Receipt: receipt})
			if (err == nil) != (v[4] == "true") {
				t.Fatalf("%s: %v", line, err)
			}
			c, err := cursorFor(f.b.transaction(f.ctx), f.b.routes["mail"].lane(normal, 1))
			if err != nil || (c.Next > 0) != (v[4] == "true") {
				t.Fatal("incorrect prefix", line, err)
			}
		default:
			t.Fatal(line)
		}
	}
}

// Force both initializers to attempt a guarded create. One reply is lost.
type racingStore struct {
	*memoryStore
	barrier sync.WaitGroup
}

func (s *racingStore) Apply(ctx context.Context, c storage.Change) error {
	if c.Writes["manifest"] != nil {
		s.barrier.Done()
		s.barrier.Wait()
	}
	return s.memoryStore.Apply(ctx, c)
}

func TestNamespaceRestart(t *testing.T) {
	f := newFixture(t)
	delete(f.db.rows, "manifest")
	f.db.loseReply = true
	s := &racingStore{memoryStore: f.db}
	s.barrier.Add(2)
	var winners [2]*Broker
	var group sync.WaitGroup
	for i := range winners {
		group.Go(func() {
			b, err := New(f.ctx, s, "flint", f.topics)
			if err != nil {
				t.Error(err)
				return
			}
			winners[i] = b
		})
	}
	group.Wait()
	if t.Failed() {
		return
	}
	if winners[0].meta.Namespace == "" || winners[0].meta.Namespace != winners[1].meta.Namespace || !bytes.Equal(winners[0].meta.SigningKey, winners[1].meta.SigningKey) {
		t.Fatal("split history")
	}
	token := winners[0].encode("actor", "query", page{After: "key"})
	if _, err := winners[1].decode("actor", "query", token); err != nil {
		t.Fatal(err)
	}
	if _, err := New(f.ctx, s, "preview", f.topics); err == nil {
		t.Fatal("opened foreign manifest")
	}
	winners[1].namespace = "preview"
	if _, err := winners[1].decode("actor", "query", token); !errors.Is(err, ErrStale) {
		t.Fatal("foreign token", err)
	}
	winners[1].namespace = "flint"
	winners[1].meta.Namespace = "other"
	if _, err := winners[1].decode("actor", "query", token); !errors.Is(err, ErrStale) {
		t.Fatal("stale history", err)
	}
}
