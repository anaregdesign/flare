package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Fits compares byte charges by subtraction before constructing any per-scope state.
func Fits(n, scopes, raw, limitN, limitScopes, budget uint64) bool {
	if n == 0 || n > limitN || scopes == 0 || scopes > min(limitScopes, math.MaxUint32) || raw > budget || n > (budget-raw)/65536 {
		return false
	}
	return scopes <= (budget-raw-n*65536)/2048
}

type Binding struct {
	Partitions uint32
	Revision   uint64
}

func grow(old, next uint32, prev, r, peer uint64, same, quiet bool) bool {
	return old > 0 && next >= old && prev < r && r == peer && same && quiet
}

func (b *Broker) inspectSelection(ctx context.Context) ([]storage.Progress, error) {
	if b.control != nil {
		members := make([]storage.Member, len(b.scopes))
		for i, s := range b.scopes {
			members[i] = storage.Member{Keyspace: storage.Keyspace(b.namespace), Scope: s, RoutingRevision: b.bindings[s.Topic].Revision}
		}
		return b.control.Inspect(ctx, members)
	}
	out := make([]storage.Progress, len(b.scopes))
	for i, s := range b.scopes {
		p, err := b.store.Inspect(ctx, s)
		if err != nil {
			return nil, err
		}
		out[i] = p
	}
	return out, nil
}

// Inspect before scanning durable cursors. Concurrent settlement can only
// advance a prefix. Short Scan pages are not evidence of exhaustion.
func (b *Broker) verifySelection(ctx context.Context) (inc []byte, used, quiet bool, err error) {
	states, err := b.inspectSelection(ctx)
	if err != nil {
		return nil, false, false, err
	}
	if len(states) != len(b.scopes) || len(states) == 0 {
		return nil, false, false, errInvariant
	}
	lanes := map[string]cursor{}
	for after := ""; ; {
		rows, e := b.store.Scan(ctx, "lane/", after, 128)
		if e != nil {
			return nil, false, false, e
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			var cur cursor
			if row.Key <= after || json.Unmarshal(row.Value, &cur) != nil || len(lanes) >= len(states) {
				return nil, false, false, errInvariant
			}
			lanes[row.Key] = cur
			after = row.Key
		}
	}
	quiet = true
	inc = states[0].Incarnation
	for i, s := range b.scopes {
		v := states[i]
		r := b.routes[s.Group]
		if len(inc) == 0 || string(inc) != string(v.Incarnation) || v.Partitions != r.partitions || len(v.Principals) != 1 || v.Principals[0] != b.principals[s.Group] {
			return nil, false, false, fmt.Errorf("mismatched Hitch binding for %s/%s", s.Topic, s.Group)
		}
		key := laneKey(s)
		cur := lanes[key]
		delete(lanes, key)
		if v.Next > cur.Next {
			return nil, false, false, errors.New("Hitch Group is ahead of the Whistle settlement prefix")
		}
		used = used || v.Next != 0 || v.End != 0 || cur.Next != 0
		quiet = quiet && v.Next == cur.Next && v.Next == v.End && cur.ID == "" && !v.LeaseActive
	}
	if len(lanes) != 0 {
		return nil, false, false, errors.New("unconfigured Whistle cursor")
	}
	return inc, used, quiet, nil
}

func (b *Broker) cutover(ctx context.Context, m *manifest, quiet bool) error {
	if len(m.Bindings) != len(b.bindings) {
		return errors.New("incompatible Whistle Topic selection")
	}
	for _, r := range b.routes {
		from, to := m.Bindings[r.topic], b.bindings[r.topic]
		private := b.bindings[r.retry]
		if from == to && m.Bindings[r.retry] == private {
			continue
		}
		same := from == m.Bindings[r.retry] && to.Partitions == private.Partitions
		if !grow(from.Partitions, to.Partitions, from.Revision, to.Revision, private.Revision, same, quiet) {
			return errors.New("unsafe Whistle routing cutover")
		}
	}
	for _, prefix := range []string{"schedule/", "body/"} {
		rows, err := b.store.Scan(ctx, prefix, "", 1)
		if err != nil {
			return err
		}
		if len(rows) != 0 {
			return errors.New("pending Whistle obligation")
		}
	}
	m.Bindings = b.bindings
	return nil
}
