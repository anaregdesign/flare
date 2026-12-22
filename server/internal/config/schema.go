package config

import (
	"errors"
	"strconv"

	hitch "github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/sdks/go/direct"
)

const productPrefix = "WHISTLE_"

// Every setting applies to the whistle command. The host resolves files
// only after validating the complete environment.
var (
	listenAddr = declare(variable[string]{
		name: "WHISTLE_LISTEN_ADDR", meaning: "TLS 1.3 listen address, port 1 to 65535",
		format: "host:port", example: "127.0.0.1:8080", scope: "whistle", rule: optional,
		parse: parseListenAddr, fallback: ptr("127.0.0.1:8080"),
	})
	healthAddr = declare(variable[string]{
		name: "WHISTLE_HEALTH_ADDR", meaning: "Private HTTP probe listener, disabled when unset",
		format: "host:port", example: "127.0.0.1:8081", scope: "whistle", rule: optional,
		parse: parseListenAddr,
	})
	tlsCert = declare(variable[string]{
		name: "WHISTLE_TLS_CERT_FILE", meaning: "Server certificate chain for the public API hostname",
		format: "PEM file path", example: "/run/whistle/tls.pem", scope: "whistle",
		rule: required, parse: nonempty,
	})
	tlsKey = declare(variable[string]{
		name: "WHISTLE_TLS_KEY_FILE", meaning: "Server private key matching the certificate chain",
		format: "PEM file path", example: "/run/whistle/tls-key.pem", scope: "whistle",
		rule: required, parse: nonempty, sensitive: true,
	})
	tlsClientCA = declare(variable[string]{
		name: "WHISTLE_TLS_CLIENT_CA_FILE", meaning: "CA bundle for incoming client certificates, up to 1 MiB",
		format: "PEM file path", example: "/run/whistle/client-ca.pem", scope: "whistle, hosting", rule: required, parse: nonempty,
	})
	tlsMetricsClientURIs = declare(variable[[]string]{
		name: "WHISTLE_TLS_METRICS_CLIENT_URIS", meaning: "Exact verified client URI grants for GET /metrics, disabled without grants",
		format: "JSON array of distinct absolute URIs", example: `["spiffe://whistle.test/metrics"]`, scope: "whistle, hosting", rule: optional, parse: parseMetricsClientURIs,
	})
	hitchMode = declare(variable[HitchMode]{
		name: "WHISTLE_HITCH_MODE", meaning: "Hitch connection mode",
		format: "direct", example: "direct", scope: "whistle, hosting", rule: optional,
		parse: parseHitchMode, fallback: ptr(Direct),
	})
	hitchSeeds = declare(variable[[]hitch.SeedStore]{
		name: "WHISTLE_HITCH_SEEDS", meaning: "Three Hitch Catalog voters with distinct positive decimal Store IDs and distinct HTTPS origins",
		format: "comma-separated id=https://host:port", example: "1=https://a:8443,2=https://b:8443,3=https://c:8443",
		scope: "whistle, hosting", rule: inDirect, parse: seedStores,
	})
	hitchEndpoint = declare(variable[string]{
		name: "WHISTLE_HITCH_ENDPOINT", meaning: "Hitch Gateway is unsupported, omit this variable",
		format: "HTTPS origin", scope: "whistle, hosting", rule: forbidden, parse: gatewayOrigin,
	})
	hitchCA = declare(variable[string]{
		name: "WHISTLE_HITCH_CA_FILE", meaning: "Store CA bundle, up to 1 MiB",
		format: "PEM file path", example: "/run/whistle/hitch-ca.pem", scope: "whistle, hosting", rule: required, parse: nonempty,
	})
	hitchCert = declare(variable[string]{
		name: "WHISTLE_HITCH_CERT_FILE", meaning: "Hitch client certificate chain with one `hitch://coordinator/<id>` URI SAN",
		format: "PEM file path", example: "/run/whistle/coordinator.pem", scope: "whistle, hosting", rule: required, parse: nonempty,
	})
	hitchKey = declare(variable[string]{
		name: "WHISTLE_HITCH_KEY_FILE", meaning: "Hitch client private key matching the coordinator certificate",
		format: "PEM file path", example: "/run/whistle/coordinator-key.pem", scope: "whistle, hosting", rule: required, parse: nonempty, sensitive: true,
	})
	hitchPolicy = declare(variable[string]{
		name: "WHISTLE_HITCH_POLICY_FILE", meaning: "Expected source and private redrive Topic bindings within the metadata budget",
		format: "JSON file path", example: "/run/whistle/messaging.json", scope: "whistle, hosting", rule: required, parse: nonempty,
	})
	namespaces = declare(variable[[]direct.Namespace]{
		name: "WHISTLE_NAMESPACES", meaning: "Explicit Namespace names and their Topics, Subscriptions, URI grants and Push destinations",
		format: "nonempty JSON array",
		scope:  "whistle, hosting", rule: optional, parse: direct.ParseNamespaces, sensitive: true,
	})

	namespacesFile = declare(variable[string]{
		name: "WHISTLE_NAMESPACES_FILE", meaning: "Mounted Namespace declarations, supply exactly one of this path and WHISTLE_NAMESPACES",
		format: "JSON file path", example: "/run/whistle/namespaces.json", scope: "whistle, hosting", rule: optional, parse: nonempty,
	})
	consumerID = declare(variable[string]{
		name: "WHISTLE_CONSUMER_ID", meaning: "Unique active Consumer, match the external roster or omit for a fresh unmanaged identity",
		format: "Hitch name", example: "worker-1", scope: "whistle, hosting", rule: optional, parse: func(v string) (string, error) {
			if !hitch.ValidKeyspace(v) {
				return "", errors.New("invalid Hitch Consumer")
			}
			return v, nil
		},
	})
	namespaceBudget = quota("WHISTLE_NAMESPACE_BUDGET", "Registered Namespace limit", 1024)
	scopeBudget     = quota("WHISTLE_SCOPE_BUDGET", "Combined source and redrive membership limit", 65536)
	metadataBytes   = quota("WHISTLE_METADATA_BYTES", "Configuration and registration metadata budget in bytes", 268435456)
)

func quota(name, meaning string, n uint64) variable[uint64] {
	return declare(variable[uint64]{name: name, meaning: meaning, format: "positive decimal integer", example: strconv.FormatUint(n, 10), scope: "whistle, hosting", rule: optional, fallback: ptr(n), parse: func(v string) (uint64, error) {
		q, err := strconv.ParseUint(v, 10, 63)
		if err != nil || q == 0 || q >= 1<<63-1 || strconv.FormatUint(q, 10) != v {
			return 0, errors.New("invalid budget")
		}
		return q, nil
	}})
}
