// Package sdk publishes and receives Whistle messages over Connect and decodes
// HTTP Push deliveries. RPCs use the caller's context and are never retried by
// the SDK.
package sdk

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
)

// Client shares a transport and one role credential.
type Client struct {
	service pbconnect.WhistleServiceClient
	token   string
}

var bearerToken = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)

// NewClient accepts an HTTPS base URL or HTTP on a literal loopback address.
// A nil httpClient selects http.DefaultClient. Redirects are disabled on a
// private copy of the client so credentials cannot be forwarded.
func NewClient(httpClient *http.Client, baseURL, token string) (*Client, error) {
	if len(token) > 4096 || !bearerToken.MatchString(token) {
		return nil, errors.New("invalid Whistle bearer token")
	}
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
		ip, err := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || err != nil || !ip.IsLoopback() {
			return nil, errors.New("Whistle requires HTTPS outside loopback")
		}
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	service := pbconnect.NewWhistleServiceClient(&client, baseURL,
		connect.WithReadMaxBytes(512<<10), connect.WithSendMaxBytes(512<<10))
	return &Client{service: service, token: token}, nil
}

func call[Req, Res any](ctx context.Context, token string, method func(context.Context, *connect.Request[Req]) (*connect.Response[Res], error), msg *Req) (*Res, error) {
	if msg == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("request required"))
	}
	req := connect.NewRequest(msg)
	req.Header().Set("Authorization", "Bearer "+token)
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
	res, err := call(ctx, c.token, c.service.Publish, &pb.PublishRequest{Message: msg})
	if err != nil {
		return nil, err
	}
	if res.Topic != msg.Topic || res.Id != msg.Id || !opaqueID.MatchString(res.PublicationId) {
		return nil, errors.New("invalid Whistle publication receipt")
	}
	return res, nil
}

// Pull waits for one delivery. Poll both lanes with a distinct consumer per
// live worker. An empty poll returns a response with Delivery and Receipt nil.
// Keep Receipt private and pass it unchanged to Ack or Nack.
func (c *Client) Pull(ctx context.Context, subscription string, lane Lane, partition uint32, consumer string) (*PullResponse, error) {
	res, err := call(ctx, c.token, c.service.Pull, &pb.PullRequest{Subscription: subscription, Lane: lane, Partition: partition, Consumer: consumer})
	if err != nil {
		return nil, err
	}
	d, r := res.Delivery, res.Receipt
	if d == nil && r == nil {
		return res, nil
	}
	if !validDelivery(d) || d.Subscription != subscription || d.Lane != lane || d.Partition != partition ||
		r == nil || r.Subscription != subscription || r.Lane != lane || r.Partition != partition || r.Consumer != consumer ||
		r.PublicationId != d.PublicationId || r.Cycle != d.Cycle || r.DeliveryId != d.DeliveryId || len(r.AckToken) != 32 {
		return nil, errors.New("invalid Whistle Pull response")
	}
	return res, nil
}

// Ack confirms durable processing. An exact replay returns the saved decision.
func (c *Client) Ack(ctx context.Context, receipt *Receipt) (*AckResponse, error) {
	if receipt == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("receipt required"))
	}
	return call(ctx, c.token, c.service.Ack, &pb.AckRequest{Receipt: receipt})
}

// Nack reports a failed attempt. Use ReasonRetryRequested,
// ReasonDependencyFailure or ReasonInvalidData.
func (c *Client) Nack(ctx context.Context, receipt *Receipt, reason Reason) (*NackResponse, error) {
	if receipt == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("receipt required"))
	}
	return call(ctx, c.token, c.service.Nack, &pb.NackRequest{Receipt: receipt, ReasonCode: reason})
}

// GetProgress reads the settled prefix and physical cursor of one partition.
func (c *Client) GetProgress(ctx context.Context, subscription string, lane Lane, partition uint32) (*GetProgressResponse, error) {
	p, err := call(ctx, c.token, c.service.GetProgress, &pb.GetProgressRequest{Subscription: subscription, Lane: lane, Partition: partition})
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
	return call(ctx, c.token, c.service.GetEvent, req)
}

// ListDeliveryHistory reads one page. Continue with NextPageToken until empty.
func (c *Client) ListDeliveryHistory(ctx context.Context, req *ListDeliveryHistoryRequest) (*ListDeliveryHistoryResponse, error) {
	return call(ctx, c.token, c.service.ListDeliveryHistory, req)
}

// ListDeadLetters reads one page of open entries without payloads.
func (c *Client) ListDeadLetters(ctx context.Context, req *ListDeadLettersRequest) (*ListDeadLettersResponse, error) {
	return call(ctx, c.token, c.service.ListDeadLetters, req)
}

// GetDeadLetter reads one entry. IncludePayload requires an additional grant.
func (c *Client) GetDeadLetter(ctx context.Context, req *GetDeadLetterRequest) (*GetDeadLetterResponse, error) {
	return call(ctx, c.token, c.service.GetDeadLetter, req)
}

// Redrive starts a new cycle for this subscription. Reuse the entire request,
// including OperationId, to reconcile a lost reply.
func (c *Client) Redrive(ctx context.Context, req *RedriveRequest) (*RedriveResponse, error) {
	return call(ctx, c.token, c.service.Redrive, req)
}

// Discard permanently resolves an open entry and releases its payload.
func (c *Client) Discard(ctx context.Context, req *DiscardRequest) (*DiscardResponse, error) {
	return call(ctx, c.token, c.service.Discard, req)
}
