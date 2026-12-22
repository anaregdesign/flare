package broker

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Every read contributing to a write becomes an exact presence/revision guard.
// New keys are guarded by absence. No automatic retry on an uncertain decision.
type transaction struct {
	ctx    context.Context
	store  storage.Store
	change storage.Change
	err    error
}

func (b *Broker) transaction(ctx context.Context) *transaction {
	tx := &transaction{ctx: ctx, store: b.store, change: storage.Change{Expected: map[string][]byte{}, Writes: map[string][]byte{}}}
	if len(b.manifestRevision) > 0 {
		tx.change.Expected["manifest"] = b.manifestRevision
	}
	return tx
}
func (tx *transaction) get(key string) ([]byte, error) {
	r, err := tx.store.Get(tx.ctx, key)
	if err != nil {
		return nil, err
	}
	if prev, ok := tx.change.Expected[key]; ok && !bytes.Equal(prev, r.Revision) {
		return nil, storage.ErrConflict
	}
	tx.change.Expected[key] = r.Revision
	return r.Value, nil
}
func read[T any](tx *transaction, key string) (*T, error) {
	data, err := tx.get(key)
	if err != nil || data == nil {
		return nil, err
	}
	v := new(T)
	if json.Unmarshal(data, v) != nil {
		return nil, errInvariant
	}
	return v, nil
}
func (tx *transaction) write(k string, v []byte) {
	if _, ok := tx.change.Expected[k]; !ok {
		tx.change.Expected[k] = nil
	}
	tx.change.Writes[k] = v
}
func (tx *transaction) put(k string, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		tx.err = err
		return
	}
	tx.write(k, data)
}
func (tx *transaction) remove(key string) {
	if tx.err != nil {
		return
	}
	if _, ok := tx.change.Expected[key]; !ok {
		if _, err := tx.get(key); err != nil {
			tx.err = err
			return
		}
	}
	if tx.change.Expected[key] != nil {
		tx.write(key, nil)
	}
}

func (b *Broker) update(ctx context.Context, fn func(*transaction) error) error {
	return b.updateBefore(ctx, time.Time{}, fn)
}

var errPollElapsed = errors.New("Pull budget elapsed before reservation")

// An optional poll deadline bounds reads and conflict retries. Once an
// Apply starts, use the caller's full context to resolve its outcome.
func (b *Broker) updateBefore(ctx context.Context, until time.Time, fn func(*transaction) error) error {
	reads := ctx
	if !until.IsZero() {
		var cancel context.CancelFunc
		reads, cancel = context.WithDeadline(ctx, until)
		defer cancel()
	}
	for attempt := range 8 {
		if !until.IsZero() && time.Until(until) <= 0 {
			return errPollElapsed
		}
		tx := b.transaction(reads)
		err := fn(tx)
		if err == nil {
			err = tx.err
		}
		// A Store may return a successful read even at the deadline.
		if !until.IsZero() {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if time.Until(until) <= 0 {
				return errPollElapsed
			}
		}
		if err == nil && len(tx.change.Writes) > 0 {
			err = b.apply(ctx, tx.change)
		}
		if !errors.Is(err, storage.ErrConflict) {
			return err
		}
		select {
		case <-reads.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errPollElapsed
		case <-time.After(time.Millisecond << attempt):
		}
	}
	return storage.ErrConflict
}

func randomBytes() []byte       { data := make([]byte, 32); rand.Read(data); return data }
func hash(v []byte) []byte      { h := sha256.Sum256(v); return h[:] }
func enc(v []byte) string       { return base64.RawURLEncoding.EncodeToString(v) }
func component(v string) string { return enc([]byte(v)) }
func serial(v uint64) string    { return fmt.Sprintf("%020d", v) }
func deadline(now, delta int64) (int64, error) {
	if now <= 0 || now > math.MaxInt64-delta {
		return 0, errInvariant
	}
	return now + delta, nil
}
func pk(id string) string            { return "publication/" + id }
func ref(id, group string) string    { return id + "/" + component(group) }
func rowKey(id, group string) string { return "row/" + ref(id, group) }
func laneKey(s storage.Scope) string {
	return "lane/" + component(s.Topic) + "/" + component(s.Group) + "/" + serial(uint64(s.Partition))
}
func historyPrefix(id, group string) string { return "archive/" + ref(id, group) + "/" }
func dueKey(prefix string, at int64, id string) string {
	return prefix + "/" + serial(uint64(at)) + "/" + id
}
func eventKey(id []byte) string { return "event/" + enc(id) }
func composite(parts ...string) []byte {
	var out []byte
	for _, p := range parts {
		out = binary.BigEndian.AppendUint32(out, uint32(len(p)))
		out = append(out, p...)
	}
	return out
}
