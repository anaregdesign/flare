package broker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func (b *Broker) GetProgress(ctx context.Context, caller string, req *pb.GetProgressRequest) (*pb.GetProgressResponse, error) {
	r, ok := b.routes[req.Subscription]
	if !ok || !b.auth(caller).canRead(r) {
		return nil, ErrDenied
	}
	if err := r.check(req.Lane, req.Partition); err != nil {
		return nil, err
	}
	return b.progress(ctx, r, req.Lane, req.Partition)
}

func (b *Broker) progress(ctx context.Context, r route, lane pb.Lane, partition uint32) (*pb.GetProgressResponse, error) {
	s := r.lane(lane, partition)
	for range 4 {
		tx := b.transaction(ctx)
		c, err := cursorFor(tx, s)
		if err != nil {
			return nil, err
		}
		var life *lifecycle
		if c.ID != "" {
			life, err = read[lifecycle](tx, rowKey(c.ID, r.group))
			if err != nil {
				return nil, err
			}
		}
		info, err := b.store.Inspect(ctx, s)
		if err != nil {
			return nil, err
		}
		if _, err = tx.get(laneKey(s)); errors.Is(err, storage.ErrConflict) {
			continue
		} else if err != nil {
			return nil, err
		}
		if life != nil {
			if _, err = tx.get(rowKey(c.ID, r.group)); errors.Is(err, storage.ErrConflict) {
				continue
			} else if err != nil {
				return nil, err
			}
		}
		if info.Next > c.Next || c.Next > info.End || c.Next-info.Next > 1 {
			return nil, errInvariant
		}
		p := &pb.GetProgressResponse{Topic: r.topic, Subscription: r.group, Lane: lane, Partition: partition, Partitions: r.partitions, HitchNext: info.Next, SettledNext: c.Next, EndOffset: info.End, OldestAgeMillis: info.OldestAgeMillis, CleanupLag: c.Next - info.Next, Backlog: info.End - c.Next}
		if life != nil {
			p.RetryAt = life.Due
			if life.State == active {
				p.ActiveAttempt = life.Attempt
			}
		}
		return p, nil
	}
	return nil, storage.ErrConflict
}

func (b *Broker) GetEvent(ctx context.Context, caller string, req *pb.GetEventRequest) (*pb.GetEventResponse, error) {
	a := b.auth(caller)
	if len(a.groups) == 0 && len(a.publishers) == 0 {
		return nil, ErrDenied
	}
	// Direct callers can supply a typed nil oneof wrapper. On the wire
	// this encodes as no lookup, so apply the same rejection on both routes.
	var id string
	switch lookup := req.GetLookup().(type) {
	case *pb.GetEventRequest_PublicationId:
		if lookup == nil {
			return nil, ErrInvalid
		}
		id = lookup.PublicationId
	case *pb.GetEventRequest_OriginalEventId:
		if lookup == nil || len(lookup.OriginalEventId) != 32 {
			return nil, ErrInvalid
		}
		found, err := read[string](b.transaction(ctx), eventKey(lookup.OriginalEventId))
		if err != nil {
			return nil, err
		}
		if found == nil {
			return nil, ErrMissing
		}
		id = *found
	default:
		return nil, ErrInvalid
	}
	if !validID(id) {
		return nil, ErrInvalid
	}
	d, err := b.publication(ctx, id, a, inspectSchedule, 0)
	if err != nil {
		return nil, err
	}
	result := &pb.GetEventResponse{PublicationId: id, Topic: d.Topic, Id: d.MessageID, AdmittedAt: d.Admitted,
		DedupExpiresAt: d.Expires, Origin: d.Origin, NotBefore: d.NotBefore, ExpiresAt: d.TTL,
		CanceledAt: d.CanceledAt, CanceledBy: d.CanceledBy}
	var visible, pending bool
	for _, group := range d.Groups {
		if !a.canRead(b.routes[group]) {
			continue
		}
		st := &pb.SubscriptionStatus{Subscription: group, State: pb.State_STATE_AWAITING_RELAY}
		result.Subscriptions = append(result.Subscriptions, st)
		if d.Schedule != pb.State_STATE_AWAITING_RELAY {
			st.State, st.HistoryExpiresAt = d.Schedule, d.HistoryEnd
			visible = true
			continue
		}
		if d.Expired[group] {
			st.State = expired
			continue
		}
		x, err := read[lifecycle](b.transaction(ctx), rowKey(id, group))
		if err != nil {
			return nil, err
		}
		if x == nil {
			pending = true
			continue
		}
		if now := max(x.Clock, b.now()); x.Expires != 0 && x.Expires <= now {
			if err = b.expire(ctx, id, group, now); !errors.Is(err, ErrMissing) {
				return nil, err
			}
			st.State = expired
			continue
		}
		result.Origin = x.Origin
		st.State, st.Revision, st.Cycle, st.Attempt = x.State, x.Revision, x.Cycle, x.Attempt
		st.RetryAt, st.DeadLetterId, st.HistoryExpiresAt = x.Due, x.Dead, x.Expires
		st.Checkpoint, st.ContinuationCount, st.FailureCount = x.Checkpoint, x.Continued, x.Failures
		visible = true
	}
	if pending {
		// A missing row can mean either pending relay or concurrent GC.
		// Recheck the shared descriptor once after all missing reads.
		current, err := read[descriptor](b.transaction(ctx), pk(id))
		if err != nil {
			return nil, err
		}
		if current == nil {
			return nil, ErrMissing
		}
		result.Origin = current.Origin
		for _, st := range result.Subscriptions {
			if st.State != pb.State_STATE_AWAITING_RELAY {
				continue
			}
			if current.Expired[st.Subscription] {
				st.State = expired
			} else {
				visible = true
			}
		}
	}
	if len(result.Subscriptions) == 0 {
		return nil, ErrDenied
	}
	if !visible {
		return nil, ErrMissing
	}
	return result, nil
}

type page struct {
	After string
	High  uint64
}

func (b *Broker) sign(actor, query string, data []byte) []byte {
	mac := hmac.New(sha256.New, b.meta.SigningKey)
	mac.Write(composite(b.namespace, b.meta.Namespace, actor, query))
	mac.Write(data)
	return mac.Sum(nil)
}
func (b *Broker) encode(actor, query string, p page) string {
	data, _ := json.Marshal(p)
	return enc(append(data, b.sign(actor, query, data)...))
}
func (b *Broker) decode(actor, query, value string) (page, error) {
	if value == "" {
		return page{}, nil
	}
	if len(value) > 2048 {
		return page{}, ErrStale
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(value)
	if err != nil || len(raw) <= sha256.Size {
		return page{}, ErrStale
	}
	data, mac := raw[:len(raw)-sha256.Size], raw[len(raw)-sha256.Size:]
	var p page
	if !hmac.Equal(mac, b.sign(actor, query, data)) || json.Unmarshal(data, &p) != nil {
		return page{}, ErrStale
	}
	return p, nil
}

const maxPageRecords = 100

func pageSize(limit uint32) int {
	if limit == 0 {
		return 50
	}
	return int(limit)
}

// A short Hitch Scan can end at a shard boundary. Read one extra entry to
// distinguish a final page from a continuation. History is pinned by revision.
func (b *Broker) page(ctx context.Context, prefix string, after string, limit uint32, upper string) ([]storage.Record, error) {
	if limit > maxPageRecords {
		return nil, ErrInvalid
	}
	rows := make([]storage.Record, 0, pageSize(limit)+1)
	for len(rows) < cap(rows) {
		part, err := b.store.Scan(ctx, prefix, after, cap(rows)-len(rows))
		if err != nil {
			return nil, err
		}
		if len(part) == 0 {
			break
		}
		for _, record := range part {
			if upper != "" && record.Key > upper {
				return rows, nil
			}
			rows = append(rows, record)
			after = record.Key
		}
	}
	return rows, nil
}
func (b *Broker) ListDeliveryHistory(ctx context.Context, caller string, req *pb.ListDeliveryHistoryRequest) (*pb.ListDeliveryHistoryResponse, error) {
	r, ok := b.routes[req.Subscription]
	if !ok || !b.auth(caller).canRead(r) {
		return nil, ErrDenied
	}
	if !validID(req.PublicationId) || req.PageSize > maxPageRecords {
		return nil, ErrInvalid
	}
	prefix := historyPrefix(req.PublicationId, r.group) + "h/"
	p, err := b.decode(caller, prefix, req.PageToken)
	if err != nil {
		return nil, err
	}
	x, err := b.visible(ctx, req.PublicationId, r.group)
	if errors.Is(err, ErrMissing) {
		if req.PageToken != "" {
			return nil, ErrStale
		}
		// A publication is queryable even before a relay binds the first
		// native frame. No attempt records exist yet for that subscription.
		d, readErr := b.publication(ctx, req.PublicationId, b.auth(caller), inspectSchedule, 0)
		if readErr != nil {
			return nil, readErr
		}
		if !d.Expired[r.group] && slices.Contains(d.Groups, r.group) {
			return &pb.ListDeliveryHistoryResponse{}, nil
		}
	}
	if err != nil {
		return nil, err
	}
	var after uint64
	if req.PageToken == "" {
		p.High = x.Revision
	} else {
		after, err = strconv.ParseUint(strings.TrimPrefix(p.After, prefix), 10, 64)
		if err != nil || after == 0 || p.After != prefix+serial(after) || after >= p.High || p.High > x.Revision {
			return nil, ErrStale
		}
	}
	rows, err := b.page(ctx, prefix, p.After, req.PageSize, prefix+serial(p.High))
	if err != nil {
		return nil, err
	}

	// Revisions are contiguous and immutable until GC. Include the lookahead
	// row so a short scan cannot silently turn into a successful final page.
	expected := min(p.High-after, uint64(pageSize(req.PageSize)+1))
	complete := uint64(len(rows)) == expected
	for i, row := range rows {
		if row.Key != prefix+serial(after+uint64(i)+1) {
			complete = false
			break
		}
	}
	if !complete {
		// Logical removal precedes physical purge. A complete prefix can
		// be served at the original visibility check, even during appends.
		_, err := b.visible(ctx, req.PublicationId, r.group)
		if errors.Is(err, ErrMissing) && req.PageToken != "" {
			return nil, ErrStale
		}
		if err != nil {
			return nil, err
		}
		return nil, errInvariant
	}

	// Field 1 is a repeated length-delimited HistoryRecord. Keep each
	// prefix size so a continuation can be fitted without rescanning.
	const maxBytes = 512 << 10
	var sizes [maxPageRecords + 1]int
	limit := min(pageSize(req.PageSize), len(rows))
	result := &pb.ListDeliveryHistoryResponse{Records: make([]*pb.HistoryRecord, 0, limit)}
	for i, row := range rows[:limit] {
		h := new(pb.HistoryRecord)
		if json.Unmarshal(row.Value, h) != nil || h.Revision != after+uint64(i)+1 {
			return nil, errInvariant
		}
		sizes[i+1] = sizes[i] + protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(h))
		if sizes[i+1] > maxBytes {
			break
		}
		result.Records = append(result.Records, h)
	}
	// Try the complete final page first. A short last record can take
	// fewer bytes than a token. Only a non-final page needs field 2.
	for n := len(result.Records); n < len(rows); n-- {
		if n == 0 {
			return nil, storage.ErrFull
		}
		p.After = rows[n-1].Key
		next := b.encode(caller, prefix, p)
		if sizes[n]+protowire.SizeTag(2)+protowire.SizeBytes(len(next)) <= maxBytes {
			result.NextPageToken = next
			break
		}
		result.Records[n-1] = nil
		result.Records = result.Records[:n-1]
	}
	if proto.Size(result) > maxBytes {
		return nil, errInvariant
	}
	return result, nil
}

func (b *Broker) ListDeadLetters(ctx context.Context, caller string, req *pb.ListDeadLettersRequest) (*pb.ListDeadLettersResponse, error) {
	a := b.auth(caller).groups[req.Subscription]
	if a.operator == "" || a.group != req.Subscription {
		return nil, ErrDenied
	}
	prefix := "dead/" + component(req.Subscription) + "/"
	p, err := b.decode(caller, prefix, req.PageToken)
	if err != nil {
		return nil, err
	}
	rows, err := b.page(ctx, prefix, p.After, req.PageSize, "")
	if err != nil {
		return nil, err
	}
	result := &pb.ListDeadLettersResponse{}
	for _, row := range rows {
		if len(result.DeadLetters) == pageSize(req.PageSize) {
			result.NextPageToken = b.encode(caller, prefix, p)
			break
		}
		dl := new(pb.DeadLetter)
		if json.Unmarshal(row.Value, dl) != nil {
			return nil, errInvariant
		}
		result.DeadLetters = append(result.DeadLetters, dl)
		p.After = row.Key
	}
	return result, nil
}
