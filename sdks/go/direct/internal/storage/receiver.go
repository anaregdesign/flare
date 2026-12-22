package storage

import (
	"context"
	"errors"
)

// All member routes share a fixed credit budget. The SDK resolves
// physical Store destinations at activation and when routes change.
var ErrInvalidReceiver = errors.New("invalid Whistle SubscribeMany plan")

// Keyspace is shared by reservation, storage and the receiver membership.
func Keyspace(namespace string) string { return "whistle." + namespace }

// Member is an immutable binding for the lifetime of one subscription set.
type Member struct {
	Keyspace                           string
	Scope                              Scope
	Owner                              string
	Incarnation                        []byte
	Epoch, Generation, RoutingRevision uint64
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

// Controls joins the same cross-Keyspace selection for discovery and cleanup.
// The caller checks individual outcomes, even on a transport error.
type Controls struct {
	Consumer string
	Inspect  func(context.Context, []Member) ([]Progress, error)
	Watch    func(context.Context, []Member) (Watch, error)
	Release  func(context.Context, []Member) []error
}
type Watch interface {
	Receive() ([]int, error)
	Close() error
}
