package broker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Simulate atomic guarded writes and immediate relay to partition 1. Native
// Group progress advances independently, only when a test models cleanup.
type memoryStore struct {
	mu           sync.Mutex
	rows         map[string]storage.Record
	revision     uint64
	logs         map[string][]storage.Frame
	next         map[storage.Scope]uint64
	incarnation  string
	loseReply    bool
	loseAckReply bool
	fail         error
	now          int64
}

func (m *memoryStore) Get(_ context.Context, key string) (storage.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.rows[key]
	r.Key = key
	return r, nil
}

func (m *memoryStore) Scan(_ context.Context, prefix, after string, limit int) ([]storage.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var rows []storage.Record
	for key, row := range m.rows {
		if key > after && strings.HasPrefix(key, prefix) {
			rows = append(rows, row)
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Key < rows[j].Key })
	return rows[:min(len(rows), limit)], nil
}

func (m *memoryStore) Apply(_ context.Context, c storage.Change) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		err := m.fail
		m.fail = nil
		return err
	}
	if len(c.Expected)+len(c.Writes) > 128 {
		return storage.ErrFull
	}
	for key, rev := range c.Expected {
		if !bytes.Equal(rev, m.rows[key].Revision) {
			return storage.ErrConflict
		}
	}
	for key, value := range c.Writes {
		if _, ok := c.Expected[key]; !ok {
			return errors.New("unguarded write")
		}
		if len(value) > 512<<10 {
			return storage.ErrFull
		}
	}
	if p := c.Publish; p != nil && (c.Writes[p.Key] == nil || len(p.Payload) > 320<<10 || len(p.Key) > 256) {
		return errors.New("unbound or oversized publication")
	}
	m.revision++
	rev := binary.BigEndian.AppendUint64(nil, m.revision)
	for key, v := range c.Writes {
		if v == nil {
			delete(m.rows, key)
		} else {
			m.rows[key] = storage.Record{Key: key, Value: bytes.Clone(v), Revision: rev}
		}
	}
	if p := c.Publish; p != nil {
		id := sha256.Sum256(rev)
		token := sha256.Sum256(id[:])
		m.logs[p.Topic] = append(m.logs[p.Topic], storage.Frame{
			ID: id[:], Token: token[:], Payload: bytes.Clone(p.Payload), Key: p.Key,
			Offset: uint64(len(m.logs[p.Topic])), Published: m.now, Appended: m.now + 1,
		})
	}
	if m.loseReply {
		m.loseReply = false
		return storage.ErrUnknown
	}
	return nil
}

func (m *memoryStore) Inspect(_ context.Context, s storage.Scope) (storage.Progress, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := storage.Progress{Partitions: 2, Principals: []string{"whistle"}, Incarnation: []byte(m.incarnation)}
	if s.Partition == 1 {
		p.Next, p.End = m.next[s], uint64(len(m.logs[s.Topic]))
	}
	return p, nil
}

func (m *memoryStore) Receive(_ context.Context, s storage.Scope, _ string, _ func(uint64)) (storage.Frame, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.Partition != 1 || m.next[s] >= uint64(len(m.logs[s.Topic])) {
		return storage.Frame{}, context.DeadlineExceeded
	}
	return m.logs[s.Topic][m.next[s]], nil
}

func (m *memoryStore) Release(context.Context, storage.Scope, string, uint64) error {
	return errors.New("unexpected transport release")
}

func (m *memoryStore) Ack(_ context.Context, s storage.Scope, _ string, token []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.next[s] >= uint64(len(m.logs[s.Topic])) || !bytes.Equal(token, m.logs[s.Topic][m.next[s]].Token) {
		return errors.New("invalid native ACK")
	}
	m.next[s]++
	if m.loseAckReply {
		m.loseAckReply = false
		return storage.ErrUnknown
	}
	return nil
}

type fixture struct {
	t      testing.TB
	ctx    context.Context
	db     *memoryStore
	b      *Broker
	topics []Topic
}

func newFixture(t testing.TB, groups ...string) *fixture {
	t.Helper()
	if len(groups) == 0 {
		groups = []string{"mail"}
	}
	topic := Topic{Name: "jobs", PublishClientURI: "publisher"}
	for _, name := range groups {
		topic.Subscriptions = append(topic.Subscriptions, Subscription{
			Name: name, PullClientURI: name + "-worker", HistoryClientURI: name + "-reader",
			RedriveTopic: "retry-" + name, Principal: "whistle", Partitions: 2,
			Operators: []Operator{
				{Name: "operator", ClientURI: name + "-operator", ReadPayload: true, Discard: true},
				{Name: "limited", ClientURI: name + "-limited"},
			},
		})
	}
	db := &memoryStore{
		rows: make(map[string]storage.Record), logs: make(map[string][]storage.Frame), next: make(map[storage.Scope]uint64),
		incarnation: "cluster", now: 1700000000000,
	}
	f := &fixture{t: t, ctx: t.Context(), db: db, topics: []Topic{topic}}
	f.restart()
	return f
}

func (f *fixture) restart() {
	f.t.Helper()
	b, err := New(f.ctx, f.db, "flint", f.topics)
	if err != nil {
		f.t.Fatal(err)
	}
	f.b = b
	b.now = func() int64 { return f.db.now }
}

func message(id string) *pb.PublishRequest {
	return &pb.PublishRequest{Message: &pb.Message{Topic: "jobs", Id: id, Data: []byte("opaque job reference"),
		Source: "flint", Type: "mail", Attributes: map[string]string{"template": "verify", "locale": "ja"}}}
}

func (f *fixture) publish(id string) *pb.PublishResponse {
	f.t.Helper()
	resp, err := f.b.Publish(f.ctx, "publisher", message(id))
	if err != nil || resp.GetDuplicate() || resp.GetPublicationId() == "" {
		f.t.Fatalf("Publish = %v, %v", resp, err)
	}
	return resp
}

func (f *fixture) bind(group string, lane pb.Lane) storage.Frame {
	f.t.Helper()
	scope := f.b.routes[group].lane(lane, 1)
	frame, err := f.db.Receive(f.ctx, scope, "native", nil)
	if err != nil {
		f.t.Fatal(err)
	}
	if settled, err := f.b.bind(f.ctx, scope, frame); err != nil || settled {
		f.t.Fatalf("bind = %v, %v", settled, err)
	}
	return frame
}

func (f *fixture) pull(group string, lane pb.Lane) *pb.PullResponse {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, time.Second)
	defer cancel()
	got, err := f.b.Pull(ctx, group+"-worker", &pb.PullRequest{Subscription: group, Lane: lane, Partition: 1, Consumer: "consumer"})
	if err != nil || got.GetDelivery() == nil || got.GetReceipt() == nil || got.Delivery.Partition != 1 ||
		got.Delivery.Lane != lane || got.Delivery.Subscription != group || got.Delivery.DeliveryId == "" ||
		got.Delivery.DeliveryId != got.Receipt.DeliveryId || len(got.Receipt.AckToken) != 32 {
		f.t.Fatalf("Pull = %v, %v", got, err)
	}
	return got
}

func (f *fixture) ack(receipt *pb.Receipt) *pb.AckResponse {
	f.t.Helper()
	resp, err := f.b.Ack(f.ctx, receipt.Subscription+"-worker", &pb.AckRequest{Receipt: receipt})
	if err != nil || resp.GetDisposition() != acknowledged {
		f.t.Fatalf("Ack = %v, %v", resp, err)
	}
	return resp
}

func (f *fixture) history(id string) []*pb.HistoryRecord {
	f.t.Helper()
	resp, err := f.b.ListDeliveryHistory(f.ctx, "mail-reader", &pb.ListDeliveryHistoryRequest{PublicationId: id, Subscription: "mail", PageSize: 100})
	if err != nil || resp.NextPageToken != "" {
		f.t.Fatalf("history = %v, %v", resp, err)
	}
	return resp.Records
}

func eventByID(id string) *pb.GetEventRequest {
	return &pb.GetEventRequest{Lookup: &pb.GetEventRequest_PublicationId{PublicationId: id}}
}

// Interleave a second operation just after a particular read. Used only by
// single-threaded tests. Nested reads must bypass the hook.
type afterRead struct {
	storage.Store
	key  string
	run  func()
	keys []string
}

func (s *afterRead) Get(ctx context.Context, key string) (storage.Record, error) {
	s.keys = append(s.keys, key)
	row, err := s.Store.Get(ctx, key)
	if key == s.key && s.run != nil {
		run := s.run
		s.run = nil
		run()
	}
	return row, err
}
