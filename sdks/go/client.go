// Package sdk publishes and receives Whistle messages through Remote or
// Direct clients and decodes HTTP Push deliveries. Calls use the caller's
// context and are never retried by the SDK.
package sdk

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
)

var namespacePattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,55}$`)

// ValidNamespace reports whether the logical name fits the Whistle Keyspace.
func ValidNamespace(name string) bool { return namespacePattern.MatchString(name) }

// Client binds one explicit Namespace to an authenticated transport.
type Client struct {
	namespace string
	service   pbconnect.WhistleServiceClient
}

// NewClient accepts an HTTPS base URL. Configure the client's TLS transport
// with a certificate carrying the caller's URI SAN. A nil httpClient selects
// http.DefaultClient. Redirects are disabled on a private copy of the client.
func NewClient(httpClient *http.Client, baseURL, namespace string) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(baseURL, "?#\\ \t\n\r") || strings.HasSuffix(u.Host, ":") {
		return nil, errors.New("invalid Whistle base URL")
	}
	if u.Port() != "" {
		if port, err := strconv.ParseUint(u.Port(), 10, 16); err != nil || port == 0 {
			return nil, errors.New("invalid Whistle port")
		}
	}
	if u.Scheme != "https" {
		return nil, errors.New("Whistle requires HTTPS")
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	service := pbconnect.NewWhistleServiceClient(&client, baseURL,
		connect.WithReadMaxBytes(512<<10), connect.WithSendMaxBytes(512<<10))
	return NewServiceClient(service, namespace)
}

// NewServiceClient wraps a trusted implementation that binds its own caller.
// Applications usually use NewClient or direct.Runtime.NewClient.
func NewServiceClient(service pbconnect.WhistleServiceClient, namespace string) (*Client, error) {
	if !ValidNamespace(namespace) {
		return nil, errors.New("invalid Whistle Namespace")
	}
	if service == nil {
		return nil, errors.New("invalid Whistle service")
	}
	return &Client{service: service, namespace: namespace}, nil
}

func call[Req, Res any](ctx context.Context, method func(context.Context, *connect.Request[Req]) (*connect.Response[Res], error), msg *Req) (*Res, error) {
	if msg == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("request required"))
	}
	req := connect.NewRequest(msg)
	res, err := method(ctx, req)
	if err != nil {
		return nil, err
	}
	return res.Msg, nil
}

// Publish submits a message. Within the seven-day deduplication window, reuse
// exactly the same producer fields to reconcile an uncertain outcome.
func (c *Client) Publish(ctx context.Context, msg *Message) (*PublishResponse, error) {
	if msg == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("message required"))
	}
	res, err := call(ctx, c.service.Publish, &pb.PublishRequest{Namespace: c.namespace, Message: msg})
	if err != nil {
		return nil, err
	}
	if res.Topic != msg.Topic || res.Id != msg.Id || !opaqueID.MatchString(res.PublicationId) {
		return nil, errors.New("invalid Whistle publication receipt")
	}
	return res, nil
}

// LookupPublish retrieves a live seven-day deduplication decision. Once the
// producer ID is reused, use GetEvent with the original publication ID instead.
func (c *Client) LookupPublish(ctx context.Context, topic, id string) (*PublishResponse, error) {
	res, err := call(ctx, c.service.LookupPublish, &pb.LookupPublishRequest{Namespace: c.namespace, Topic: topic, Id: id})
	if err != nil {
		return nil, err
	}
	if !res.Duplicate || res.Topic != topic || res.Id != id || !opaqueID.MatchString(res.PublicationId) {
		return nil, errors.New("invalid Whistle publication lookup")
	}
	return res, nil
}

// CancelScheduled cancels an unreleased publication. Reuse the publication
// ID to reconcile an uncertain outcome.
func (c *Client) CancelScheduled(ctx context.Context, publicationID string) (*CancelScheduledResponse, error) {
	res, err := call(ctx, c.service.CancelScheduled, &pb.CancelScheduledRequest{Namespace: c.namespace, PublicationId: publicationID})
	if err != nil {
		return nil, err
	}
	if res.PublicationId != publicationID || res.State != StateCanceled || res.Actor != "publisher" {
		return nil, errors.New("invalid Whistle cancellation receipt")
	}
	return res, nil
}

// Pull waits for one delivery. Poll both lanes with a distinct consumer per
// live worker. An empty poll returns a response with Delivery and Receipt nil.
// Keep Receipt private and pass it unchanged to ExtendLease, Ack or Nack.
func (c *Client) Pull(ctx context.Context, subscription string, lane Lane, partition uint32, consumer string) (*PullResponse, error) {
	res, err := call(ctx, c.service.Pull, &pb.PullRequest{Namespace: c.namespace, Subscription: subscription, Lane: lane, Partition: partition, Consumer: consumer})
	if err != nil {
		return nil, err
	}
	d, r := res.Delivery, res.Receipt
	if d == nil && r == nil {
		return res, nil
	}
	if !validDelivery(d, 32) || d.Namespace != c.namespace || d.PushDeadline != 0 || d.Subscription != subscription || d.Lane != lane || d.Partition != partition ||
		r == nil || r.Namespace != c.namespace || r.Subscription != subscription || r.Lane != lane || r.Partition != partition || r.Consumer != consumer ||
		r.PublicationId != d.PublicationId || r.Cycle != d.Cycle || r.DeliveryId != d.DeliveryId || len(r.AckToken) != 32 {
		return nil, errors.New("invalid Whistle Pull response")
	}
	return res, nil
}

// Ack confirms durable processing. An exact replay returns the saved decision.
func (c *Client) Ack(ctx context.Context, receipt *Receipt) (*AckResponse, error) {
	if receipt == nil || receipt.Namespace != c.namespace {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("receipt required"))
	}
	return call(ctx, c.service.Ack, &pb.AckRequest{Namespace: c.namespace, Receipt: receipt})
}

// Nack reports a failed attempt. Use ReasonRetryRequested,
// ReasonDependencyFailure or ReasonInvalidData.
func (c *Client) Nack(ctx context.Context, receipt *Receipt, reason Reason) (*NackResponse, error) {
	if receipt == nil || receipt.Namespace != c.namespace {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("receipt required"))
	}
	return call(ctx, c.service.Nack, &pb.NackRequest{Namespace: c.namespace, Receipt: receipt, ReasonCode: reason})
}

// ExtendLease requests an absolute UTC Unix millisecond deadline on a live
// Pull attempt. Continue using the same receipt and the returned deadline.
func (c *Client) ExtendLease(ctx context.Context, receipt *Receipt, deadline int64) (*ExtendLeaseResponse, error) {
	if receipt == nil || receipt.Namespace != c.namespace || deadline <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("receipt and positive deadline required"))
	}
	res, err := call(ctx, c.service.ExtendLease, &pb.ExtendLeaseRequest{Namespace: c.namespace, Receipt: receipt, Deadline: deadline})
	if err != nil {
		return nil, err
	}
	if res.Deadline < deadline {
		return nil, errors.New("invalid Whistle lease deadline")
	}
	return res, nil
}

// GetSubscription reads the shared flow limits, activity and control revision.
func (c *Client) GetSubscription(ctx context.Context, subscription string) (*GetSubscriptionResponse, error) {
	res, err := call(ctx, c.service.GetSubscription, &pb.GetSubscriptionRequest{Namespace: c.namespace, Subscription: subscription})
	if err != nil {
		return nil, err
	}
	if res.Subscription != subscription {
		return nil, errors.New("invalid Whistle Subscription response")
	}
	return res, nil
}

// SetPaused guards a pause or resume by the control revision. Retry a lost
// response with the same operation ID and identical request.
func (c *Client) SetPaused(ctx context.Context, req *SetPausedRequest) (*SetPausedResponse, error) {
	if req != nil {
		if req.Namespace != "" && req.Namespace != c.namespace {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("different Whistle Namespace"))
		}
		req = proto.CloneOf(req)
		req.Namespace = c.namespace
	}
	res, err := call(ctx, c.service.SetPaused, req)
	if err != nil {
		return nil, err
	}
	if res.Subscription != req.Subscription || res.OperationId != req.OperationId || res.Paused != req.Paused ||
		res.Revision == 0 || res.Revision-1 != req.ExpectedRevision {
		return nil, errors.New("invalid Whistle pause receipt")
	}
	return res, nil
}

// GetProgress reads the settled prefix and physical cursor of one partition.
func (c *Client) GetProgress(ctx context.Context, subscription string, lane Lane, partition uint32) (*GetProgressResponse, error) {
	p, err := call(ctx, c.service.GetProgress, &pb.GetProgressRequest{Namespace: c.namespace, Subscription: subscription, Lane: lane, Partition: partition})
	if err != nil {
		return nil, err
	}
	if p.Subscription != subscription || p.Lane != lane || p.Partition != partition || partition >= p.Partitions ||
		p.HitchNext > p.SettledNext || p.SettledNext > p.EndOffset || p.CleanupLag != p.SettledNext-p.HitchNext ||
		p.CleanupLag > 1 || p.Backlog != p.EndOffset-p.SettledNext {
		return nil, errors.New("invalid Whistle GetProgress response")
	}
	return p, nil
}

// GetEvent reads visible subscription states by publication or original event ID.
func (c *Client) GetEvent(ctx context.Context, req *GetEventRequest) (*GetEventResponse, error) {
	if req != nil {
		if req.Namespace != "" && req.Namespace != c.namespace {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("different Whistle Namespace"))
		}
		req = proto.CloneOf(req)
		req.Namespace = c.namespace
	}
	return call(ctx, c.service.GetEvent, req)
}

// ListDeliveryHistory reads one page. Continue with NextPageToken until empty.
func (c *Client) ListDeliveryHistory(ctx context.Context, req *ListDeliveryHistoryRequest) (*ListDeliveryHistoryResponse, error) {
	if req != nil {
		if req.Namespace != "" && req.Namespace != c.namespace {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("different Whistle Namespace"))
		}
		req = proto.CloneOf(req)
		req.Namespace = c.namespace
	}
	return call(ctx, c.service.ListDeliveryHistory, req)
}

// ListDeadLetters reads one page of open entries without payloads.
func (c *Client) ListDeadLetters(ctx context.Context, req *ListDeadLettersRequest) (*ListDeadLettersResponse, error) {
	if req != nil {
		if req.Namespace != "" && req.Namespace != c.namespace {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("different Whistle Namespace"))
		}
		req = proto.CloneOf(req)
		req.Namespace = c.namespace
	}
	return call(ctx, c.service.ListDeadLetters, req)
}

// GetDeadLetter reads one entry. IncludePayload requires an additional grant.
func (c *Client) GetDeadLetter(ctx context.Context, req *GetDeadLetterRequest) (*GetDeadLetterResponse, error) {
	if req != nil {
		if req.Namespace != "" && req.Namespace != c.namespace {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("different Whistle Namespace"))
		}
		req = proto.CloneOf(req)
		req.Namespace = c.namespace
	}
	return call(ctx, c.service.GetDeadLetter, req)
}

// Redrive starts a new cycle for this subscription. Reuse the entire request,
// including OperationId, to reconcile a lost reply.
func (c *Client) Redrive(ctx context.Context, req *RedriveRequest) (*RedriveResponse, error) {
	if req != nil {
		if req.Namespace != "" && req.Namespace != c.namespace {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("different Whistle Namespace"))
		}
		req = proto.CloneOf(req)
		req.Namespace = c.namespace
	}
	return call(ctx, c.service.Redrive, req)
}

// Discard permanently resolves an open entry and releases its payload.
func (c *Client) Discard(ctx context.Context, req *DiscardRequest) (*DiscardResponse, error) {
	if req != nil {
		if req.Namespace != "" && req.Namespace != c.namespace {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("different Whistle Namespace"))
		}
		req = proto.CloneOf(req)
		req.Namespace = c.namespace
	}
	return call(ctx, c.service.Discard, req)
}
