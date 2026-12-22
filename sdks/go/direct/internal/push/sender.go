// Package push delivers JSON messages to an operator-configured subscriber.
package push

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/anaregdesign/whistle/sdks/go/internal/checkpoint"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials/idtoken"
)

// Sender is bound to a single destination and can be shared across workers.
type Sender struct {
	endpoint string
	bearer   string
	identity *auth.Credentials
	client   http.Client
}

var bearerToken = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)

// New configures HTTPS with a Google ID token audience or a static bearer.
// Plain HTTP is restricted to literal loopback addresses for development.
func New(endpoint, audience, bearer string) (*Sender, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(endpoint, "#\\ \t\n\r") || strings.HasSuffix(u.Host, ":") {
		return nil, errors.New("invalid push endpoint")
	}
	if u.Port() != "" {
		if port, err := strconv.ParseUint(u.Port(), 10, 16); err != nil || port == 0 {
			return nil, errors.New("invalid push endpoint port")
		}
	}
	if u.Scheme == "https" {
		if (audience == "") == (bearer == "") {
			return nil, errors.New("HTTPS push requires exactly one of audience and bearer")
		}
	} else {
		ip, err := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || err != nil || !ip.IsLoopback() || audience != "" {
			return nil, errors.New("push requires HTTPS except for local HTTP without a Google ID token")
		}
	}
	if bearer != "" && !bearerToken.MatchString(bearer) {
		return nil, errors.New("invalid push bearer token")
	}
	s := &Sender{endpoint: endpoint, bearer: bearer}
	// Never forward the payload or credentials to a redirect target.
	s.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if audience != "" {
		if strings.TrimSpace(audience) != audience || strings.ContainsAny(audience, "\r\n") {
			return nil, errors.New("invalid push audience")
		}
		s.identity, err = idtoken.NewCredentials(&idtoken.Options{
			Audience:           audience,
			ComputeTokenFormat: idtoken.ComputeTokenFormatStandard,
		})
		if err != nil {
			return nil, errors.New("could not initialize push ID token credentials")
		}
	}
	return s, nil
}

// Send attaches a non-nil offer and returns the marker on a valid 409.
// The broker checks timeliness, progress and policy under the active lease.
// The caller owns retries and acknowledgment. Errors omit URLs, credentials,
// response text and payloads because they can contain secrets.
func (s *Sender) Send(ctx context.Context, body []byte, offer *uint64) (int, uint64, error) {
	// The broker owns the dispatch budget, including ID token acquisition.
	if _, ok := ctx.Deadline(); !ok {
		return 0, 0, errors.New("missing Push deadline")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, 0, errors.New("invalid push request")
	}
	if offer != nil {
		req.Header.Set(checkpoint.Offer, strconv.FormatUint(*offer, 10))
	}
	req.GetBody = nil // Never replay this reservation on a transport retry.
	req.Header.Set("Content-Type", "application/json")
	bearer := s.bearer
	if s.identity != nil {
		token, err := s.identity.Token(ctx)
		if err != nil || token == nil || token.Value == "" {
			return 0, 0, errors.New("could not obtain push ID token")
		}
		bearer = token.Value
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, 0, ctx.Err()
		}
		return 0, 0, errors.New("push request failed")
	}
	defer resp.Body.Close()
	if offer != nil && resp.StatusCode == http.StatusConflict {
		if n, ok := checkpoint.Parse(resp.Header, checkpoint.Marker); ok && n > 0 {
			return resp.StatusCode, n, nil
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, 0, fmt.Errorf("push subscriber returned HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, 0, nil
}
