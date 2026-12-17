package hitchstore

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/anaregdesign/flare/server/internal/storage"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

type readSpace struct {
	*sdk.Keyspace
	result *sdk.GetResponse
	pages  []*sdk.ScanResponse
	scans  []*sdk.ScanRequest
	err    error
}

func (s *readSpace) Get(context.Context, *sdk.GetRequest) (*sdk.GetResponse, error) {
	return s.result, s.err
}

func (s *readSpace) Scan(_ context.Context, req *sdk.ScanRequest) (*sdk.ScanResponse, error) {
	s.scans = append(s.scans, proto.CloneOf(req))
	page := s.pages[0]
	s.pages = s.pages[1:]
	return page, s.err
}

func row(key string) *sdk.Record {
	return &sdk.Record{Key: []byte(key), Value: []byte("value"), Revision: []byte("opaque")}
}

func TestGet(t *testing.T) {
	space := &readSpace{result: &sdk.GetResponse{}}
	store := Store{space: space}
	got, err := store.Get(t.Context(), "one")
	if err != nil || got.Key != "one" || got.Revision != nil || got.Value != nil {
		t.Fatalf("absent = %v, %v", got, err)
	}
	space.result.Record = row("one")
	got, err = store.Get(t.Context(), "one")
	if err != nil || got.Key != "one" || string(got.Value) != "value" || string(got.Revision) != "opaque" {
		t.Fatalf("present = %v, %v", got, err)
	}
	space.result.Record.Value = nil
	got, err = store.Get(t.Context(), "one")
	if err != nil || got.Value == nil || len(got.Value) != 0 || got.Revision == nil {
		t.Fatalf("empty value confused with absence: %v, %v", got, err)
	}
	for _, bad := range []*sdk.GetResponse{nil, {Record: row("wrong")}, {Record: &sdk.Record{Key: []byte("one")}}} {
		space.result = bad
		if _, err := store.Get(t.Context(), "one"); err == nil {
			t.Fatal("accepted invalid Get result")
		}
	}
	space.err = context.Canceled
	if _, err := store.Get(t.Context(), "one"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get = %v", err)
	}
}

func TestScanFollowsEmptyPagesWithoutLosingBinaryKeys(t *testing.T) {
	const prefix = "index\xff"
	const after = prefix + "a"
	space := &readSpace{pages: []*sdk.ScanResponse{
		{NextPageToken: []byte("more")},
		{Records: []*sdk.Record{row(after + "\x00"), row(after + "\x00b")}, NextPageToken: []byte("later")},
		{},
	}}
	store := Store{space: space}
	rows, err := store.Scan(t.Context(), prefix, after, 4)
	if err != nil || len(rows) != 2 || rows[0].Key != after+"\x00" || rows[1].Key != after+"\x00b" ||
		string(rows[0].Revision) != "opaque" || len(space.scans) != 2 {
		t.Fatalf("first Scan = %v, %v", rows, err)
	}
	first, second := space.scans[0], space.scans[1]
	if first.Limit != 4 || string(first.Range.Start) != after+"\x00" || string(first.Range.End) != "indey" ||
		!proto.Equal(first.Range, second.Range) || len(first.PageToken) > 0 || string(second.PageToken) != "more" {
		t.Fatalf("unexpected scan requests %v", space.scans)
	}
	rows, err = store.Scan(t.Context(), prefix, rows[1].Key, 4)
	if err != nil || len(rows) != 0 || string(space.scans[2].Range.Start) != after+"\x00b\x00" {
		t.Fatalf("second Scan = %v, %v", rows, err)
	}
}

func TestScanBounds(t *testing.T) {
	space := &readSpace{pages: []*sdk.ScanResponse{{}, {}}}
	store := Store{space: space}
	if _, err := store.Scan(t.Context(), "\xff", "", 512); err != nil || !bytes.Equal(space.scans[0].Range.Start, []byte{255}) ||
		space.scans[0].Range.End != nil || space.scans[0].Limit != 128 {
		t.Fatalf("unbounded range %v, %v", space.scans, err)
	}
	after := "ab" + strings.Repeat("\xff", maxKeyBytes-2)
	if _, err := store.Scan(t.Context(), "a", after, 1); err != nil || string(space.scans[1].Range.Start) != "ac" {
		t.Fatalf("full length key = %v", err)
	}
	if rows, err := store.Scan(t.Context(), "ab", after, 1); err != nil || len(rows) != 0 || len(space.scans) != 2 {
		t.Fatalf("exhausted prefix = %v, %v", rows, err)
	}
	if _, err := store.Scan(t.Context(), "a", "b", 1); err == nil {
		t.Fatal("accepted foreign cursor")
	}
	for _, bad := range [][]*sdk.ScanResponse{
		{nil},
		{{Records: []*sdk.Record{row("b")}}},
		{{Records: []*sdk.Record{row("a2"), row("a1")}}},
		{{Records: []*sdk.Record{row("a1"), row("a1")}}},
		{{NextPageToken: []byte("stuck")}, {NextPageToken: []byte("stuck")}},
	} {
		space.pages = bad
		if _, err := store.Scan(t.Context(), "a", "", 2); err == nil {
			t.Fatal("invalid scan accepted")
		}
	}
}

func TestScanCapacityError(t *testing.T) {
	space := &readSpace{pages: []*sdk.ScanResponse{nil}, err: connect.NewError(connect.CodeResourceExhausted, errors.New("scan limit"))}
	store := Store{space: space}
	if _, err := store.Scan(t.Context(), "a", "", 1); !errors.Is(err, storage.ErrFull) {
		t.Fatalf("Scan = %v", err)
	}
}
