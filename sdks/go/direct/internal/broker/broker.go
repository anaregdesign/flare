// Package broker coordinates durable delivery. A successful settlement is
// always durable before the independent native transport ACK.
package broker

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/camp/workerpool"

	"github.com/anaregdesign/hitch/sdk"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

var (
	ErrInvalid   = errors.New("invalid request")
	ErrDenied    = errors.New("access denied")
	ErrMissing   = errors.New("record not found")
	ErrStale     = errors.New("stale or conflicting decision")
	ErrUsed      = errors.New("ID already used with different content")
	errInvariant = errors.New("inconsistent persistent state")
)

const (
	normal       = pb.Lane_LANE_NORMAL
	redrive      = pb.Lane_LANE_REDRIVE
	ready        = pb.State_STATE_READY
	active       = pb.State_STATE_ACTIVE
	waiting      = pb.State_STATE_RETRY_WAITING
	acknowledged = pb.State_STATE_ACKNOWLEDGED
	held         = pb.State_STATE_DEAD_LETTERED
	queued       = pb.State_STATE_REDRIVE_QUEUED
	discarded    = pb.State_STATE_DISCARDED
	expired      = pb.State_STATE_EXPIRED
	ttlExpired   = pb.State_STATE_TTL_EXPIRED
	window       = int64(7 * 24 * time.Hour / time.Millisecond)
	retention    = int64(30 * 24 * time.Hour / time.Millisecond)
	lease        = int64(30 * time.Second / time.Millisecond)
)

type Sender interface {
	Send(context.Context, []byte) (int, error)
}
type Operator struct {
	Name, ClientURI      string
	ReadPayload, Discard bool
}
type Topic struct {
	Name, PublishClientURI string
	TickInterval           time.Duration
	TickOnAssignment       bool
	Subscriptions          []Subscription
}
type Subscription struct {
	Retry                                               RetryPolicy
	MinInterval, PushTimeout                            time.Duration
	MaxInFlight                                         uint32
	Name, RedriveTopic, PullClientURI, HistoryClientURI string
	Push                                                Sender
	Operators                                           []Operator
	Partitions                                          uint32
	Principal                                           string
}
type route struct {
	policy                   RetryPolicy
	minInterval, pushTimeout time.Duration
	maxInFlight              uint32
	topic, group, retry      string
	partitions               uint32
	push                     Sender
}

func (r route) lane(l pb.Lane, p uint32) storage.Scope {
	t := r.topic
	if l == redrive {
		t = r.retry
	}
	return storage.Scope{Topic: t, Group: r.group, Partition: p}
}
func (r route) check(l pb.Lane, p uint32) error {
	if (l != normal && l != redrive) || p >= r.partitions {
		return ErrInvalid
	}
	return nil
}

type access struct {
	publisher, group, operator string
	consume, payload, discard  bool
	tickOnAssignment           bool
	tickInterval               time.Duration // Only the source publisher can own the reserved tick namespace.
}

// A caller may have several explicit grants. A Subscription is globally
// unique in this broker, so grants never spill into another Topic or Group.
type grants struct {
	publishers  map[string]access
	groups      map[string]access
	hasOperator bool
}

func (g grants) canRead(r route) bool {
	_, publisher := g.publishers[r.topic]
	_, member := g.groups[r.group]
	return publisher || member
}

func (g grants) canReadAny(groups []string) bool {
	for _, group := range groups {
		if _, ok := g.groups[group]; ok {
			return true
		}
	}
	return false
}

type manifest struct {
	Namespace, Scope                  string
	SigningKey, Incarnation, Topology []byte
}
type Broker struct {
	namespace   string
	metrics     *brokerMetrics
	store       storage.Store
	routes      map[string]route
	topics      map[string][]string
	grants      map[string]grants
	scopes      []storage.Scope
	assignments []*assignment // fixed until this worker run is joined
	meta        manifest
	now         func() int64
	alarm       maintenanceAlarm
	pool        atomic.Pointer[workerpool.Pool]
	pullReady   map[storage.Scope]chan struct{}
	publishGate [256]chan struct{}
	binding     sync.Map // publication ID -> channel closed when the first local bind returns
}

func (b *Broker) grant(caller string, a access) error {
	if caller == "" {
		return errors.New("missing client URI")
	}
	g := b.grants[caller]
	if a.publisher != "" {
		if g.publishers == nil {
			g.publishers = make(map[string]access)
		}
		g.publishers[a.publisher] = a
	} else {
		if g.groups == nil {
			g.groups = make(map[string]access)
		}
		prev := g.groups[a.group]
		if a.operator != "" {
			if prev.operator != "" {
				return errors.New("ambiguous operator client URI")
			}
			g.hasOperator = true
			prev.operator, prev.payload, prev.discard = a.operator, a.payload, a.discard
		}
		prev.consume = prev.consume || a.consume
		prev.group = a.group
		g.groups[a.group] = prev
	}
	b.grants[caller] = g
	return nil
}

func (b *Broker) auth(caller string) grants { return b.grants[caller] }

func New(ctx context.Context, store storage.Store, namespace string, topics []Topic) (*Broker, error) {
	b := &Broker{
		namespace: namespace, store: store, routes: map[string]route{}, topics: map[string][]string{},
		grants: map[string]grants{}, now: func() int64 { return time.Now().UnixMilli() },

		pullReady: make(map[storage.Scope]chan struct{}),
	}
	for i := range b.publishGate {
		b.publishGate[i] = make(chan struct{}, 1)
	}
	seen := map[string]bool{}
	var layout []string
	var incarnation []byte
	var used bool
	for _, t := range topics {
		if !sdk.ValidKeyspace(t.Name) || seen[t.Name] || len(t.Subscriptions) == 0 {
			return nil, errors.New("invalid Topic configuration")
		}
		seen[t.Name] = true
		if t.TickInterval != 0 && !ValidTickInterval(t.TickInterval) {
			return nil, errors.New("invalid tick interval")
		}
		if err := t.ValidateAcquisition(); err != nil {
			return nil, err
		}
		if err := b.grant(t.PublishClientURI, access{publisher: t.Name, tickInterval: t.TickInterval, tickOnAssignment: t.TickOnAssignment}); err != nil {
			return nil, err
		}
		for _, s := range t.Subscriptions {
			if _, exists := b.routes[s.Name]; exists || !sdk.ValidKeyspace(s.Name) || !sdk.ValidKeyspace(s.RedriveTopic) || seen[s.RedriveTopic] || s.Partitions == 0 || s.Partitions > 256 || s.Principal == "" || (s.PullClientURI == "") == (s.Push == nil) {
				return nil, errors.New("invalid subscription configuration")
			}
			seen[s.RedriveTopic] = true
			if s.PullClientURI != "" {
				if err := b.grant(s.PullClientURI, access{group: s.Name, consume: true}); err != nil {
					return nil, err
				}
			}
			if s.HistoryClientURI != "" {
				if err := b.grant(s.HistoryClientURI, access{group: s.Name}); err != nil {
					return nil, err
				}
			}
			operators := map[string]bool{}
			for _, op := range s.Operators {
				if !sdk.ValidKeyspace(op.Name) || operators[op.Name] {
					return nil, errors.New("invalid operator identity")
				}
				operators[op.Name] = true
				if err := b.grant(op.ClientURI, access{group: s.Name, operator: op.Name, payload: op.ReadPayload, discard: op.Discard}); err != nil {
					return nil, err
				}
			}
			if len(operators) == 0 {
				return nil, errors.New("a DLQ operator is required")
			}
			r, err := deliveryRoute(t.Name, s)
			if err != nil {
				return nil, err
			}
			b.routes[s.Name] = r
			b.topics[t.Name] = append(b.topics[t.Name], s.Name)
			layout = append(layout, fmt.Sprintf("v3:%s:%s:%s:%d:%t:%d:%d:%d:%d:%t:%d:%d:%d",
				t.Name, s.Name, s.RedriveTopic, s.Partitions, s.Push != nil, r.policy.MaxAttempts,
				r.policy.InitialBackoff, r.policy.MaxBackoff, r.policy.Multiplier, r.policy.Jitter,
				r.maxInFlight, r.minInterval, r.pushTimeout))
			for _, l := range []pb.Lane{normal, redrive} {
				for p := range s.Partitions {
					if len(b.scopes) >= 256 {
						return nil, errors.New("too many subscription partitions")
					}
					scope := r.lane(l, p)
					info, err := store.Inspect(ctx, scope)
					if err != nil {
						return nil, fmt.Errorf("verify Topic %s Group %s: %w", scope.Topic, s.Name, err)
					}
					if len(incarnation) == 0 {
						incarnation = info.Incarnation
					}
					if info.Partitions != s.Partitions || len(incarnation) == 0 || !bytes.Equal(incarnation, info.Incarnation) || !slices.Equal(info.Principals, []string{s.Principal}) {
						return nil, errors.New("Hitch Group differs from configured policy")
					}
					// An external consumer must never advance the protected Group
					// beyond our durable settlement prefix.
					cur, err := cursorFor(b.transaction(ctx), scope)
					if err != nil {
						return nil, err
					}
					used = used || info.Next != 0 || info.End != 0 || cur.Next != 0
					if info.Next > cur.Next {
						return nil, errors.New("Hitch Group is ahead of the Whistle settlement prefix")
					}
					b.scopes = append(b.scopes, scope)

					if r.push == nil {
						b.pullReady[scope] = make(chan struct{}, 1)
					}
				}
			}
		}
		sort.Strings(b.topics[t.Name])
	}
	if len(seen) == 0 || len(seen) > 64 {
		return nil, errors.New("invalid Topic count")
	}
	sort.Strings(layout)
	schema, _ := json.Marshal(layout)
	topology := hash(schema)
	verify := func(m *manifest) error {
		if m == nil || m.Scope != namespace || len(m.SigningKey) != 32 || m.Namespace == "" || !bytes.Equal(m.Topology, topology) || !bytes.Equal(incarnation, m.Incarnation) {
			return errors.New("Whistle Keyspace manifest mismatch")
		}
		b.meta = *m
		return nil
	}
	err := b.update(ctx, func(tx *transaction) error {
		m, err := read[manifest](tx, "manifest")
		if err != nil {
			return err
		}
		if m == nil {
			rows, err := store.Scan(ctx, "", "", 1)
			if err != nil {
				return err
			}
			if used || len(rows) != 0 {
				// A competing initializer may have won between Get and Scan.
				winner, err := read[manifest](b.transaction(ctx), "manifest")
				if err != nil {
					return err
				}
				return verify(winner)
			}
			m = &manifest{Scope: namespace, Namespace: rand.Text(), SigningKey: randomBytes(), Topology: topology, Incarnation: incarnation}
			tx.put("manifest", m)
		}
		return verify(m)
	})
	if errors.Is(err, storage.ErrUnknown) {
		// Never resubmit an uncertain create. Only a durable decision is usable.
		var winner *manifest
		winner, err = read[manifest](b.transaction(ctx), "manifest")
		if err == nil {
			err = verify(winner)
		}
	}
	if err != nil {
		return nil, err
	}
	return b, nil
}
