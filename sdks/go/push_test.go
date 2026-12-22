package sdk_test

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func pushDelivery() *sdk.Delivery {
	d := delivery()
	d.PushDeadline = 11000
	return d
}

func TestScalePartition(t *testing.T) {
	rows, err := os.ReadFile("testdata/partition.tsv")
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range strings.Split(strings.TrimSpace(string(rows)), "\n") {
		var p uint32
		var want bool
		if _, err := fmt.Sscan(row, &p, &want); err != nil {
			t.Fatal(err)
		}
		d := pushDelivery()
		d.Partition, d.Origin.Partition = p, p
		body, err := protojson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sdk.DecodePush(bytes.NewReader(body)); (err == nil) != want {
			t.Fatalf("partition %d accepted=%t want=%t", p, err == nil, want)
		}
	}
}

func TestDecodePush(t *testing.T) {
	for _, lane := range []sdk.Lane{sdk.LaneNormal, sdk.LaneRedrive} {
		d := pushDelivery()
		d.Lane = lane
		d.Attempt = 65567
		d.Message.NotBefore, d.Message.ExpiresAt = 100, d.Deadline
		if lane == sdk.LaneRedrive {
			d.Partition, d.Cycle, d.TransportEventId[0] = 0, 1, 2
		}
		d.Message.Data = make([]byte, 256<<10)
		d.Message.Attributes["large"] = strings.Repeat("\x01", 16<<10-100)
		raw, err := (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		got, err := sdk.DecodePush(bytes.NewReader(raw))
		if err != nil || !proto.Equal(got, d) {
			t.Fatalf("decoding %v changed the delivery: %v", lane, err)
		}
	}
}

func TestRejectInvalidPush(t *testing.T) {
	for _, edit := range []func(*sdk.Delivery){
		func(d *sdk.Delivery) { d.Message = nil },
		func(d *sdk.Delivery) { d.Message.Data = make([]byte, 256<<10+1) },
		func(d *sdk.Delivery) { d.Message.Source = strings.Repeat("s", 16<<10) },
		func(d *sdk.Delivery) { d.Message.Id = "bad id" },
		func(d *sdk.Delivery) { d.Origin = nil },
		func(d *sdk.Delivery) { d.Origin.EventId = nil },
		func(d *sdk.Delivery) { d.Origin.Offset++ },
		func(d *sdk.Delivery) { d.DeliveryId = "" },
		func(d *sdk.Delivery) { d.PublicationId = strings.Repeat("s", 257) },
		func(d *sdk.Delivery) { d.Attempt = 65568 },
		func(d *sdk.Delivery) { d.Message.NotBefore = -1 },
		func(d *sdk.Delivery) { d.Message.NotBefore = d.PushDeadline },
		func(d *sdk.Delivery) { d.Message.ExpiresAt = d.Deadline - 1 },
		func(d *sdk.Delivery) { d.PushDeadline = 0 },
		func(d *sdk.Delivery) { d.PushDeadline = d.Deadline + 1 },
		func(d *sdk.Delivery) { d.Lane = sdk.LaneRedrive },
		func(d *sdk.Delivery) { d.Lane = 0 },
	} {
		d := pushDelivery()
		edit(d)
		body, err := protojson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sdk.DecodePush(bytes.NewReader(body)); err == nil {
			t.Error("accepted malformed delivery")
		}
	}
	raw, err := protojson.Marshal(pushDelivery())
	if err != nil {
		t.Fatal(err)
	}
	body := string(raw)
	for _, bad := range []string{"", body + "{}", body[:len(body)-1] + `,"receipt":{"ackToken":"secret"}}`} {
		if _, err := sdk.DecodePush(strings.NewReader(bad)); err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("expected safe decode error, got %v", err)
		}
	}
	r := &io.LimitedReader{R: strings.NewReader(body + strings.Repeat(" ", 1<<20)), N: 1 << 20}
	if _, err := sdk.DecodePush(r); err == nil || r.N != (1<<19)-1 {
		t.Fatalf("oversized body: error %v, remaining %d", err, r.N)
	}
}
