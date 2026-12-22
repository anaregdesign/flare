// Package storage defines the guarded persistence and transport operations
// required by Whistle. All keys are within one dedicated Hitch Keyspace.
package storage

import (
	"context"
	"errors"
)

var (
	ErrUnavailable       = errors.New("assignment route unavailable")
	ErrAssignmentChanged = errors.New("native Assignment changed")
	ErrConflict          = errors.New("storage revision changed")
	ErrUnknown           = errors.New("commit outcome unknown")
	ErrFull              = errors.New("storage capacity exhausted")
)

type Record struct {
	Key      string
	Value    []byte
	Revision []byte // nil for absence
}

type Publication struct {
	Topic, Key string // Key must also be written by the transaction
	Payload    []byte
}

type Change struct {
	Expected map[string][]byte // nil revision means absent
	Writes   map[string][]byte // nil value means delete
	Publish  *Publication
}

type Scope struct {
	Topic, Group string
	Partition    uint32
}

type Frame struct {
	ID, Payload, Token  []byte
	Key                 string
	Offset              uint64
	Published, Appended int64 // Unix milliseconds
}

type Progress struct {
	Owner, Assigned             string
	LeaseActive                 bool
	Managed                     bool
	Generation, RoutingRevision uint64
	Epoch                       uint64
	Partitions                  uint32
	Next, End                   uint64
	OldestAgeMillis             int64
	Principals                  []string
	Incarnation                 []byte
}

type Store interface {
	// Get returns Record{Key:key} for absence.
	Get(ctx context.Context, key string) (Record, error)
	// Scan returns up to limit rows with the prefix, strictly after the full
	// key 'after' (empty starts at prefix). Short pages may have more rows.
	Scan(ctx context.Context, prefix, after string, limit int) ([]Record, error)
	// Apply implements one guarded transaction. Never blindly resubmit an
	// uncertain operation. Return ErrConflict on a rejected precondition.
	Apply(ctx context.Context, change Change) error
	Inspect(ctx context.Context, scope Scope) (Progress, error)
	Release(ctx context.Context, scope Scope, owner string, epoch uint64) error
	Ack(ctx context.Context, scope Scope, owner string, token []byte) error
}
