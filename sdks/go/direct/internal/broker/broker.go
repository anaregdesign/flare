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
	"maps"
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
	Send(ctx context.Context, body []byte, offer *uint64) (status int, marker uint64, err error)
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
	MaxInFlight, MaxContinuations                       uint32
	Name, RedriveTopic, PullClientURI, HistoryClientURI string
	Push                                                Sender
	Operators                                           []Operator
	Partitions                                          uint32
	Principal                                           string
}
type route struct {
	policy                        RetryPolicy
	minInterval, pushTimeout      time.Duration
	maxInFlight, maxContinuations uint32
	topic, group, retry           string
	partitions                    uint32
	push                          Sender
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
	Bindings                          map[string]Binding
	Namespace, Scope                  string
	SigningKey, Incarnation, Topology []byte
}
type Broker struct {
	manifestRevision []byte
	control          *storage.Controls
	bindings         map[string]Binding
	principals       map[string]string
	namespace        string
	metrics          *brokerMetrics
	store            storage.Store
	routes           map[string]route
	topics           map[string][]string
	grants           map[string]grants
	scopes           []storage.Scope
	assignments      []*assignment // fixed until this worker run is joined
	meta             manifest
	now              func() int64
	alarm            maintenanceAlarm
	pool             atomic.Pointer[workerpool.Pool]
	pullReady        map[storage.Scope]chan struct{}
	publishGate      [256]chan struct{}
	binding          sync.Map // publication ID -> channel closed when the first local bind returns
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
	return Configured(ctx, store, namespace, topics, nil, nil)
}
func Configured(ctx context.Context, store storage.Store, namespace string, topics []Topic, bindings map[string]Binding, control *storage.Controls) (*Broker, error) {
	b := &Broker{
		bindings: bindings, control: control, principals: map[string]string{},
		namespace: namespace, store: store, routes: map[string]route{}, topics: map[string][]string{},
		grants: map[string]grants{}, now: func() int64 { return time.Now().UnixMilli() },

		pullReady: make(map[storage.Scope]chan struct{}),
	}
	for i := range b.publishGate {
		b.publishGate[i] = make(chan struct{}, 1)
	}
	seen := map[string]bool{}
	var layout []string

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
			if _, exists := b.routes[s.Name]; exists || !sdk.ValidKeyspace(s.Name) || !sdk.ValidKeyspace(s.RedriveTopic) || seen[s.RedriveTopic] || s.Partitions == 0 || s.Principal == "" || (s.PullClientURI == "") == (s.Push == nil) {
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
			b.principals[s.Name] = s.Principal
			b.topics[t.Name] = append(b.topics[t.Name], s.Name)
			binding := fmt.Sprintf("v4:%s:%s:%s:%t:%d:%d:%d:%d:%t:%d:%d:%d",
				t.Name, s.Name, s.RedriveTopic, s.Push != nil, r.policy.MaxAttempts,
				r.policy.InitialBackoff, r.policy.MaxBackoff, r.policy.Multiplier, r.policy.Jitter,
				r.maxInFlight, r.minInterval, r.pushTimeout)
			// Keep the exact v4 identity when disabled. Enabled stores reject old
			// writers and changes to the continuation policy, even across restart.
			if r.maxContinuations != 0 {
				binding += fmt.Sprintf(":continue-v1:%d", r.maxContinuations)
			}
			layout = append(layout, binding)
			for _, l := range []pb.Lane{normal, redrive} {
				for p := range s.Partitions {
					scope := r.lane(l, p)
					b.scopes = append(b.scopes, scope)

					if r.push == nil {
						b.pullReady[scope] = make(chan struct{}, 1)
					}
				}
			}
		}
		sort.Strings(b.topics[t.Name])
	}
	if len(seen) == 0 {
		return nil, errors.New("invalid Topic count")
	}
	incarnation, used, quiet, err := b.verifySelection(ctx)
	if err != nil {
		return nil, err
	}
	sort.Strings(layout)
	schema, _ := json.Marshal(layout)
	topology := hash(schema)
	verify := func(m *manifest) error {
		if m == nil || m.Scope != namespace || len(m.SigningKey) != 32 || m.Namespace == "" || !bytes.Equal(m.Topology, topology) || !bytes.Equal(incarnation, m.Incarnation) {
			return errors.New("Whistle Keyspace manifest mismatch")
		}
		if !maps.Equal(m.Bindings, bindings) {
			return errors.New("Whistle routing revision mismatch")
		}
		b.meta = *m
		return nil
	}
	err = b.update(ctx, func(tx *transaction) error {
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
			m = &manifest{Bindings: bindings, Scope: namespace, Namespace: rand.Text(), SigningKey: randomBytes(), Topology: topology, Incarnation: incarnation}
			tx.put("manifest", m)
		} else if !maps.Equal(m.Bindings, bindings) && bytes.Equal(m.Topology, topology) && m.Scope == namespace && bytes.Equal(m.Incarnation, incarnation) {
			if err := b.cutover(ctx, m, quiet); err != nil {
				return err
			}
			tx.put("manifest", m)
		}
		return verify(m)
	})
	if errors.Is(err, storage.ErrUnknown) || (err == nil && len(bindings) > 0) {
		// Resolve an uncertain create without replay. Pin the durable revision
		// so a host still running after cutover cannot commit a stale write,
		// including local-only scheduling or settlement.
		tx := b.transaction(ctx)
		var winner *manifest
		winner, err = read[manifest](tx, "manifest")
		if err == nil {
			err = verify(winner)
			if len(bindings) > 0 {
				b.manifestRevision = tx.change.Expected["manifest"]
				if len(b.manifestRevision) == 0 {
					return nil, errInvariant
				}
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return b, nil
}
