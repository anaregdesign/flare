package direct

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"

	wh "github.com/anaregdesign/whistle/sdks/go"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/broker"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/identity"
	"github.com/anaregdesign/whistle/sdks/go/direct/internal/storage"
)

// Config describes a trusted broker host. Policy is the complete Hitch
// bootstrap manifest. Namespaces use WHISTLE_NAMESPACES. The host
// resolves only outbound Push token_file references via ReadCredential.
// MetricsClientURIs grants access to the scrape endpoint when nonempty.
type Config struct {
	Hitch             sdk.DirectConfig
	Namespaces        []Namespace
	Policy            []byte
	ReadCredential    func(reference string) ([]byte, error)
	MetricsClientURIs []string
}

// Namespace binds one logical name to its Topic and Subscription declarations.
type Namespace struct {
	Name   string          `json:"name"`
	Topics json.RawMessage `json:"topics"`
}

// ParseNamespaces checks the envelope and retains the exact routing JSON.
func ParseNamespaces(raw string) ([]Namespace, error) {
	ns, err := array[Namespace]([]byte(raw))
	if err != nil {
		return nil, err
	}
	if err = validateNamespaces(ns); err != nil {
		return nil, err
	}
	return ns, nil
}

func validateNamespaces(ns []Namespace) error {
	if len(ns) == 0 || len(ns) > 32 {
		return errors.New("expected 1 to 32 Whistle Namespaces")
	}
	seen := make(map[string]bool, len(ns))
	for _, n := range ns {
		if !wh.ValidNamespace(n.Name) || seen[n.Name] {
			return errors.New("invalid or duplicate Whistle Namespace")
		}
		if _, err := array[topic](n.Topics); err != nil {
			return fmt.Errorf("invalid Namespace topics: %w", err)
		}
		seen[n.Name] = true
	}
	return nil
}

// Keyspaces reports the exact storage reservations for a validated config.
func (c Config) Keyspaces() []string {
	result := make([]string, len(c.Namespaces))
	for i, n := range c.Namespaces {
		result[i] = storage.Keyspace(n.Name)
	}
	return result
}

type setup struct {
	namespace, keyspace string
	digest              [sha256.Size]byte
	topics              []broker.Topic
}

func (c Config) prepare() ([]setup, error) {
	if err := validateNamespaces(c.Namespaces); err != nil {
		return nil, err
	}
	if len(c.Policy) > 1<<20 {
		return nil, errors.New("invalid Hitch policy size")
	}
	principal, err := coordinator(c.Hitch.Credentials.Certificate)
	if err != nil {
		return nil, err
	}
	if err = ValidateMetricsClientURIs(c.MetricsClientURIs); err != nil {
		return nil, err
	}
	used := credentials{readValue: c.ReadCredential, seen: make(map[string]bool)}
	out := make([]setup, len(c.Namespaces))
	for i, keyspace := range c.Keyspaces() {
		ns := c.Namespaces[i]
		policy, err := manifest(c.Policy, keyspace, principal)
		if err != nil {
			return nil, fmt.Errorf("Hitch policy: %w", err)
		}
		topics, err := routes(string(ns.Topics), policy.topics, principal, used)
		if err != nil {
			return nil, fmt.Errorf("Whistle routes: %w", err)
		}
		out[i] = setup{namespace: ns.Name, keyspace: keyspace, digest: policy.digest, topics: topics}
	}
	return out, nil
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
