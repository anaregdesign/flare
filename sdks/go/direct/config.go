package direct

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"regexp"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/identity"
)

// Config describes a trusted broker host. Policy is the complete Hitch
// bootstrap manifest. Topics uses the same JSON as WHISTLE_TOPICS. The host
// resolves only outbound Push token_file references via ReadCredential.
// MetricsClientURIs grants access to the scrape endpoint when nonempty.
type Config struct {
	Hitch             sdk.DirectConfig
	Keyspace          string
	Policy            []byte
	Topics            string
	ReadCredential    func(reference string) ([]byte, error)
	MetricsClientURIs []string
}

type setup struct {
	digest [sha256.Size]byte
	topics []broker.Topic
}

func (c Config) prepare() (*setup, error) {
	if !sdk.ValidKeyspace(c.Keyspace) || len(c.Policy) > 1<<20 {
		return nil, errors.New("invalid Whistle Keyspace or policy size")
	}
	principal, err := coordinator(c.Hitch.Credentials.Certificate)
	if err != nil {
		return nil, err
	}
	policy, err := manifest(c.Policy, c.Keyspace, principal)
	if err != nil {
		return nil, fmt.Errorf("Hitch policy: %w", err)
	}
	used := credentials{readValue: c.ReadCredential, seen: make(map[string]bool)}
	s := &setup{digest: policy.digest}
	if err := ValidateMetricsClientURIs(c.MetricsClientURIs); err != nil {
		return nil, err
	}
	s.topics, err = routes(c.Topics, policy.topics, principal, used)
	if err != nil {
		return nil, fmt.Errorf("Whistle routes: %w", err)
	}
	return s, nil
}

var coordinatorURI = regexp.MustCompile(`^hitch://coordinator/([A-Za-z0-9][A-Za-z0-9._-]{0,127})$`)

// Match the single Hitch URI used by the SDK, never a configured alias or CN.
func coordinator(cert tls.Certificate) (string, error) {
	if len(cert.Certificate) == 0 {
		return "", errors.New("missing Hitch leaf certificate")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil || leaf.IsCA {
		return "", errors.New("invalid Hitch leaf certificate")
	}
	var principal string
	for _, uri := range leaf.URIs {
		if uri.Scheme != "hitch" {
			continue
		}
		match := coordinatorURI.FindStringSubmatch(uri.String())
		if match == nil || principal != "" {
			return "", errors.New("expected a single Hitch coordinator URI SAN")
		}
		principal = match[1]
	}
	if principal == "" {
		return "", errors.New("missing Hitch coordinator URI SAN")
	}
	return principal, nil
}

// ValidateMetricsClientURIs checks the optional scrape allowlist.
func ValidateMetricsClientURIs(uris []string) error {
	seen := make(map[string]bool, len(uris))
	for _, uri := range uris {
		if !identity.Valid(uri) || seen[uri] {
			return errors.New("invalid or duplicate metrics client URI")
		}
		seen[uri] = true
	}
	return nil
}
