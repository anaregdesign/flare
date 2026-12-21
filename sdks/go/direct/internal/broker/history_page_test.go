package broker

import (
	"errors"
	"strings"
	"testing"

	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
	"google.golang.org/protobuf/proto"
)

// Use synthetic history fields to reach the wire limit without changing
// production identity limits or creating more than 100 records per page.
func TestHistoryPageWireBudget(t *testing.T) {
	const budget = 512 << 10
	const reader = "mail-reader"
	for _, tc := range []struct {
		name    string
		lengths []int
		limit   int
		target  int // encoded page size including any required token
	}{
		{"varint boundaries", []int{127, 128, 16383, 16384}, 3, 0},
		{"final exact", []int{260000, 260000}, 2, budget},
		{"final overflow", []int{260000, 260000}, 2, budget + 1},
		{"token exact", []int{260000, 260000, 300}, 2, budget},
		{"token overflow", []int{260000, 260000, 300}, 2, budget + 1},
		{"short tail replaces token", []int{260000, 260000, 10}, 3, budget - 30},
		{"no positive prefix", []int{budget - 40, 1024}, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			id := f.publish("one").PublicationId
			f.bind("mail", normal)
			prefix := historyPrefix(id, "mail") + "h/"
			records := make([]*pb.HistoryRecord, len(tc.lengths))
			for i, size := range tc.lengths {
				h := &pb.HistoryRecord{Revision: uint64(i + 1)}
				h.Actor = strings.Repeat("x", size-8)
				h.Actor = strings.Repeat("x", len(h.Actor)+size-proto.Size(h))
				if proto.Size(h) != size {
					t.Fatalf("wanted %d bytes, got %d", size, proto.Size(h))
				}
				records[i] = h
			}
			// The oracle serializes each entire candidate, including the actual
			// token tied to that candidate's last key and the pinned revision.
			candidate := func(start, end int) (*pb.ListDeliveryHistoryResponse, int) {
				pageResult := &pb.ListDeliveryHistoryResponse{Records: records[start:end]}
				if end < len(records) {
					pageResult.NextPageToken = f.b.encode(reader, prefix, page{After: prefix + serial(uint64(end)), High: uint64(len(records))})
				}
				wireBytes, err := proto.Marshal(pageResult)
				if err != nil {
					t.Fatal(err)
				}
				return pageResult, len(wireBytes)
			}
			if tc.target != 0 {
				// For the short tail, fit the complete page without a token.
				end := tc.limit
				_, size := candidate(0, end)
				records[1].Actor += strings.Repeat("x", tc.target-size)
				if _, actual := candidate(0, end); actual != tc.target {
					t.Fatalf("page size %d, want %d", actual, tc.target)
				}
			}
			if err := f.b.update(f.ctx, func(tx *transaction) error {
				x, err := read[lifecycle](tx, rowKey(id, "mail"))
				if err != nil {
					return err
				}
				for _, h := range records {
					x.append(tx, h)
				}
				tx.put(rowKey(id, "mail"), x)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			req := &pb.ListDeliveryHistoryRequest{PublicationId: id, Subscription: "mail", PageSize: uint32(tc.limit)}
			for start := 0; start < len(records); {
				var want *pb.ListDeliveryHistoryResponse
				for end := start + 1; end <= min(start+tc.limit, len(records)); end++ {
					if v, n := candidate(start, end); n <= budget {
						want = v
					}
				}
				got, err := f.b.ListDeliveryHistory(f.ctx, reader, req)
				if want == nil {
					if !errors.Is(err, storage.ErrFull) || got != nil {
						t.Fatalf("no record fits, err=%v", err)
					}
					return
				}
				if err != nil || !proto.Equal(got, want) {
					t.Fatalf("page at %d contains %d records, want %d with matching continuation, err=%v", start, len(got.GetRecords()), len(want.Records), err)
				}
				start += len(got.Records)
				req.PageToken = got.NextPageToken
			}
		})
	}
}
