package storage

import (
	"context"
	"errors"
)

// All member routes share a fixed credit budget. The SDK resolves
// physical Store destinations at activation and when routes change.
var ErrInvalidReceiver = errors.New("invalid Whistle SubscribeMany plan (at most 8192 members and 8 distinct Store destinations)")

// Keyspace is shared by reservation, storage and the receiver membership.
func Keyspace(namespace string) string { return "whistle." + namespace }

// Member is an immutable binding for the lifetime of one subscription set.
type Member struct {
	Keyspace    string
	Scope       Scope
	Owner       string
	Incarnation []byte
	Epoch       uint64
}

// Delivery carries either one member error without credit, or an optional
// event and one credit. Park returns credit and a function to resume.
type Delivery struct {
	Index   int
	Epoch   uint64
	Frame   *Frame
	Err     error
	Release func()
	Park    func() func()
}

type Receiver interface {
	Receive() (*Delivery, error)
	Refresh(index int, epoch uint64) error
	Close() error
}

type OpenReceiver func(context.Context, []Member) (Receiver, error)
