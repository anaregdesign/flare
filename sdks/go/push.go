package sdk

import (
	"bytes"
	"errors"
	"io"
	"regexp"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var name = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]{0,63}$`)

var opaqueID = regexp.MustCompile(`^[!-~]{1,256}$`)

func validDelivery(d *Delivery, maxAttempt uint32) bool {
	m := d.GetMessage()
	o := d.GetOrigin()
	if m == nil || !ValidNamespace(d.Namespace) || !name.MatchString(m.Topic) || !name.MatchString(m.Id) ||
		len(m.Data) == 0 || len(m.Data) > 256<<10 || proto.Size(m)-len(m.Data) > 16<<10 ||
		!name.MatchString(d.Subscription) || d.Partition == ^uint32(0) || len(d.TransportEventId) != 32 ||
		o == nil || o.Partition == ^uint32(0) || len(o.EventId) != 32 || d.Attempt < 1 || d.Attempt > maxAttempt ||
		m.NotBefore < 0 || d.Deadline <= m.NotBefore || m.ExpiresAt != 0 && d.Deadline > m.ExpiresAt ||
		!opaqueID.MatchString(d.PublicationId) || !opaqueID.MatchString(d.DeliveryId) {
		return false
	}
	if d.Lane == LaneNormal {
		return d.Cycle == 0 && d.Partition == o.Partition && d.Offset == o.Offset && bytes.Equal(d.TransportEventId, o.EventId)
	}
	return d.Lane == LaneRedrive && d.Cycle > 0 && !bytes.Equal(d.TransportEventId, o.EventId)
}

// DecodePush reads one Protobuf JSON Delivery from a Push request body of up
// to 512 KiB. Authenticate the request before decoding and check the expected
// Namespace, Subscription and Topic before processing. Allow time for the HTTP response
// before PushDeadline. Return HTTP 2xx only on success.
func DecodePush(r io.Reader) (*Delivery, error) {
	const maxBytes = 512 << 10
	if r == nil {
		return nil, errors.New("missing Whistle Push body")
	}
	body, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil || len(body) > maxBytes {
		return nil, errors.New("unreadable or oversized Whistle Push body")
	}
	var d Delivery
	if protojson.Unmarshal(body, &d) != nil || !validDelivery(&d, 65567) ||
		d.PushDeadline <= d.Message.NotBefore || d.PushDeadline > d.Deadline {
		return nil, errors.New("invalid Whistle Push delivery")
	}
	return &d, nil
}
