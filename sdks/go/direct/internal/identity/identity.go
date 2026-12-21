// Package identity defines Whistle's exact client URI identity.
package identity

import (
	"crypto/tls"
	"net/url"
	"strings"
)

// Valid accepts a single absolute URI in the form returned by crypto/x509.
// Grants compare that URI verbatim. There is no prefix or wildcard matching.
func Valid(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.IsAbs() && u.Hostname() != "" && u.User == nil &&
		!strings.ContainsAny(raw, "*?#") && !strings.Contains(u.Path, "*") && u.String() == raw
}

// ClientIdentity trusts only the verified leaf. A TLS listener may also
// accept certificate-free probes, which have no client identity.
func ClientIdentity(state *tls.ConnectionState) string {
	if state == nil || len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return ""
	}
	leaf := state.VerifiedChains[0][0]
	if leaf == nil || len(leaf.URIs) != 1 || leaf.URIs[0] == nil {
		return ""
	}
	raw := leaf.URIs[0].String()
	if !Valid(raw) {
		return ""
	}
	return raw
}
