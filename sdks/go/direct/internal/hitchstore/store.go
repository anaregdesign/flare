// Package hitchstore implements Whistle persistence using one dedicated Hitch
// Keyspace. The caller owns the SDK client and provisions the Topic policy.
package hitchstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

const (
	maxKeyBytes   = 16 << 10
	maxValueBytes = 512 << 10
	maxOperations = 128
)

type keyspace interface {
	Get(context.Context, *sdk.GetRequest) (*sdk.GetResponse, error)
	Scan(context.Context, *sdk.ScanRequest) (*sdk.ScanResponse, error)
	PrepareApply(context.Context, *sdk.ApplyRequest) (*sdk.ApplyRequest, error)
	Apply(context.Context, *sdk.ApplyRequest) (*sdk.ApplyResponse, error)
	LookupApply(context.Context, *sdk.ApplyRequest) (*sdk.ApplyResponse, error)
	Inspect(context.Context, sdk.Subscription) (*sdk.ClusterInspectResponse, error)
	Subscribe(context.Context, sdk.Subscription, *uint64, uint32, uint32) (*sdk.SubscriptionStream, error)
	ReleaseAssignment(context.Context, sdk.Subscription, uint64) error
	Ack(context.Context, sdk.Subscription, []byte) (uint64, error)
}

type Store struct {
	space        keyspace
	policyDigest [sha256.Size]byte
	mu           sync.Mutex
	incarnation  []byte
}

var _ storage.Store = (*Store)(nil)

// New borrows the Keyspace. Inspect the provisioned Groups before serving.
func New(space *sdk.Keyspace, policyDigest [sha256.Size]byte) *Store {
	return &Store{space: space, policyDigest: policyDigest}
}

func storageError(err error) error {
	switch {
	case errors.Is(err, sdk.ErrTransactionConflict):
		return storage.ErrConflict
	case errors.Is(err, sdk.ErrResourceExhausted):
		return storage.ErrFull
	default:
		return err
	}
}

func record(r *sdk.Record) (storage.Record, error) {
	if len(r.GetKey()) == 0 || len(r.Key) > maxKeyBytes || len(r.Revision) == 0 || len(r.Value) > maxValueBytes {
		return storage.Record{}, errors.New("invalid Hitch record")
	}
	value := r.Value
	if value == nil {
		// Protobuf omits an empty bytes field. Reserve nil for absent rows.
		value = []byte{}
	}
	return storage.Record{Key: string(r.Key), Value: value, Revision: r.Revision}, nil
}

func (s *Store) Get(ctx context.Context, key string) (storage.Record, error) {
	result, err := s.space.Get(ctx, &sdk.GetRequest{Key: []byte(key)})
	if err != nil {
		return storage.Record{}, storageError(err)
	}
	if result == nil || result.Record != nil && string(result.Record.Key) != key {
		return storage.Record{}, errors.New("invalid Hitch Get response")
	}
	if result.Record == nil {
		return storage.Record{Key: key}, nil
	}
	return record(result.Record)
}

// prefixEnd returns the exclusive upper bound in unsigned byte order.
// An all-0xff prefix extends to the end of the Keyspace.
func prefixEnd(prefix string) []byte {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] != 0xff {
			b[i]++
			return b[:i+1]
		}
	}
	return nil
}

func (s *Store) Scan(ctx context.Context, prefix, after string, limit int) ([]storage.Record, error) {
	if limit <= 0 || len(prefix) > maxKeyBytes || len(after) > maxKeyBytes || (after != "" && !strings.HasPrefix(after, prefix)) {
		return nil, errors.New("invalid Whistle scan bounds")
	}
	bounds := &sdk.KeyRange{End: prefixEnd(prefix)}
	switch {
	case len(after) == maxKeyBytes:
		bounds.Start = prefixEnd(after)
		if bounds.Start == nil || !bytes.HasPrefix(bounds.Start, []byte(prefix)) {
			return nil, nil
		}
	case after != "":
		bounds.Start = []byte(after + "\x00")
	case prefix != "":
		bounds.Start = []byte(prefix)
	}
	req := &sdk.ScanRequest{Range: bounds, Limit: uint32(min(limit, maxOperations))}
	for {
		page, err := s.space.Scan(ctx, req)
		if err != nil {
			return nil, storageError(err)
		}
		if page == nil || len(page.Records) > int(req.Limit) {
			return nil, errors.New("invalid Hitch Scan response")
		}
		// An empty shard or a page of invisible keys can have a continuation.
		// The storage API has only a last-key cursor, so never expose such an
		// empty page as evidence that the prefix is exhausted.
		if len(page.Records) == 0 && len(page.NextPageToken) > 0 {
			if bytes.Equal(req.PageToken, page.NextPageToken) {
				return nil, errors.New("Hitch Scan made no progress")
			}
			req.PageToken = page.NextPageToken
			continue
		}
		rows := make([]storage.Record, len(page.Records))
		for i, r := range page.Records {
			row, err := record(r)
			if err != nil {
				return nil, err
			}
			if row.Key <= after || !strings.HasPrefix(row.Key, prefix) {
				return nil, errors.New("out-of-range or unordered Hitch record")
			}
			rows[i], after = row, row.Key
		}
		return rows, nil
	}
}
