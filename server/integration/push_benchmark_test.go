package integration

import (
	"net/http"
	"time"

	"github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/proto"
)

// The receiver rejects only the first attempt of "first". Use the broker's
// decision clock to isolate scheduling delay beyond the required backoff.
func (p *phase) checkPushRetry(job *publication, pushes []*sdk.Delivery) {
	p.t.Helper()
	if len(pushes) != 2 {
		p.t.Fatalf("expected one rejected Push and one retry, got %d attempts", len(pushes))
	}
	first, retry := pushes[0], pushes[1]
	if first.Attempt != 1 || retry.Attempt != 2 || first.DeliveryId == retry.DeliveryId ||
		first.PublicationId != job.pub.PublicationId || retry.PublicationId != first.PublicationId ||
		!proto.Equal(first.Message, job.msg) || !proto.Equal(retry.Message, job.msg) ||
		first.Lane != sdk.LaneNormal || retry.Lane != sdk.LaneNormal || !proto.Equal(first.Origin, retry.Origin) {
		p.t.Fatal("wrong Push retry identity, payload or origin")
	}
	h := p.history(job.pub.PublicationId, "push")
	if len(h) != 4 || h[0].DeliveryId != first.DeliveryId || h[1].DeliveryId != first.DeliveryId ||
		h[1].Outcome != sdk.StateRetryWaiting || h[1].ReasonCode != sdk.ReasonHTTPRejected ||
		h[1].HttpStatus != http.StatusServiceUnavailable || h[1].RetryAt-h[1].FinishedAt != 1000 ||
		h[2].DeliveryId != retry.DeliveryId || h[2].ReservedAt < h[1].RetryAt ||
		h[3].DeliveryId != retry.DeliveryId || h[3].Outcome != sdk.StateAcknowledged || h[3].HttpStatus != http.StatusNoContent {
		p.t.Fatal("wrong Push rejection, retry deadline or settlement")
	}
	p.record("PushRetryOvershoot", time.Duration(h[2].ReservedAt-h[1].RetryAt)*time.Millisecond, nil)
}
