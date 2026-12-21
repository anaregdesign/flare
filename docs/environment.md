# Server environment contract

[Flashlight #135](https://github.com/anaregdesign/flashlight/issues/135),
[Searchlight #10](https://github.com/anaregdesign/searchlight/issues/10) and
[Whistle #37](https://github.com/anaregdesign/whistle/issues/37) share these rules.
The [reference](configuration.md) gives command scopes, formats, defaults,
provisioning steps and product constraints. Its table comes from
[schema.go](../server/internal/config/schema.go). Command loaders select the
applicable declarations. Cross-field checks also run before serving.
Only the host reads the process environment. The [Go SDK](../sdks/go/contract.md)
receives explicit configuration. Hitch Direct and Gateway describe storage
access independently of the application's Direct or Remote SDK route.

## Glossary

| ID | Term | Definition | Used by |
| --- | --- | --- | --- |
| CT01 | Product prefix | One of `FLASHLIGHT_`, `SEARCHLIGHT_`, `WHISTLE_`, followed by a case-sensitive suffix. | CFG-07 |
| CT02 | Scope | Commands and conditions under which a setting is read. Outside this scope the host ignores the setting unless an explicit prohibition applies. | CFG-01, CFG-06 |
| CT03 | Slot | Classification of one lookup as missing, empty, invalid or valid. Missing means the key is absent. Empty includes whitespace alone. Invalid is a nonempty value rejected by its parser. | CFG-01, CFG-03 |
| CT04 | Rule | A required key needs a valid value. An optional key may be absent. A forbidden key must be absent. | CFG-01, CFG-03 |
| CT05 | Default | Typed value supplied for a missing optional key with a declared fallback. | CFG-04 |
| CT06 | Profile | Supported Hitch routes. Flashlight and Searchlight use `both`. Whistle uses `directOnly`. | CFG-02, CFG-05 |
| CT07 | Snapshot | Fixed lookup results for one startup. The host must keep the environment stable while loading. | CFG-06, CFG-07 |
| CT08 | Sensitive | Setting whose raw value and parser diagnostics may contain private data. The reference may show a synthetic path. | CFG-03 |
| ENV01 | `LISTEN_ADDR` | Incoming Server address with numeric port 1 through 65535. | CFG-01, CFG-04 |
| ENV02 | `METRICS_LISTEN_ADDR` | Separate background metrics listener where supported. | CFG-01 |
| ENV03 | `TLS_CERT_FILE` | Incoming Server certificate chain path. | CFG-01 |
| ENV04 | `TLS_KEY_FILE` | Incoming Server private key path. | CFG-01 |
| ENV05 | `TLS_CLIENT_CA_FILE` | Trust roots for incoming client certificates. | CFG-01 |
| ENV06 | `HITCH_MODE` | Hitch route selector. The wire values are `direct` and `gateway`. | CFG-02, CFG-05 |
| ENV07 | `HITCH_SEEDS` | Three Hitch Direct Catalog voters with explicit Store IDs and HTTPS origins. | CFG-02 |
| ENV08 | `HITCH_ENDPOINT` | One Hitch Gateway HTTPS origin. | CFG-02 |
| ENV09 | `NAMESPACES` | Explicit [Namespace](namespace.md) registrations. Whistle derives `whistle.<namespace>`. | CFG-01 |
| ENV10 | `HITCH_CA_FILE` | Trust roots for Hitch servers. | CFG-01 |
| ENV11 | `HITCH_CERT_FILE` | Data client certificate chain path for Hitch. | CFG-01 |
| ENV12 | `HITCH_KEY_FILE` | Data client private key path for Hitch. | CFG-01 |
| ENV13 | `HITCH_OPERATION_TIMEOUT` | Per-operation Hitch timeout where supported. | CFG-04 |
| ENV14 | `TLS_METRICS_CLIENT_URIS` | JSON array of exact [application identities](authentication.md) allowed to scrape metrics. Omission grants no access. | CFG-01, AUTH-02 |

Product-specific identifiers are defined by the Variable and Meaning columns
of the reference. Use `_ADDR` for listeners, `_FILE` for paths, `_TIMEOUT`
and `_INTERVAL` for Go durations, `_BYTES` for byte counts and `_MODE` for
exclusive choices. Keep each documented unit. HTTP, RPC and storage timeouts
measure different operations. Listener defaults, TLS policy and command
names are local to a product.

## Decisions and evidence

All theorem names below are in the `ServerConfig` namespace of
[Configuration.lean](../formal/Configuration.lean). The Go comparison uses
[TestConfigurationVectors](../server/internal/config/environment_test.go).

| ID | Observable contract | Proven for classified inputs | Tested Go path |
| --- | --- | --- | --- |
| CFG-01 | Reject missing required keys in scope. | `required_iff`, `missing_required` | `read` |
| CFG-02 | Accept exactly the selected valid Hitch destination with the other key absent. | `direct_iff`, `gateway_iff` | `readRoute`, `TestSeedGrammar` |
| CFG-03 | Reject empty and invalid values, including present forbidden keys. Suppress sensitive parse details. | `forbidden_iff`, `invalid_rejected` cover decisions only | `read`, `TestSensitiveSetting` |
| CFG-04 | Apply a default exactly when its optional key is missing. Otherwise an absent optional key is omitted. | `default_iff` | `read` |
| CFG-05 | Reject unsupported modes. Only Whistle defaults a missing mode to Direct. | `unsupported`, `direct_iff` | `readRoute` |
| CFG-06 | For the same command and snapshot the route decision is deterministic. | `deterministic` | repeat `readRoute` |
| CFG-07 | Changing another product's settings preserves the decision. | `isolated` | repeat with foreign prefixes |

A valid Direct example uses `HITCH_MODE=direct` and
`HITCH_SEEDS=1=https://a:8443,2=https://b:8443,3=https://c:8443`.
Keep the product prefix on both keys and omit `HITCH_ENDPOINT`.
Store IDs are distinct positive decimal uint64 values without leading zeros.
Each distinct seed HTTPS origin needs an explicit decimal port from 1 through
65535 without leading zeros. Host case does not distinguish voters. A path,
user information, query or fragment is invalid. Preserve the ID when
reordering entries. Gateway requires `HITCH_MODE=gateway` and one endpoint
such as `https://gateway:8443`. A Gateway port is optional. Omit the seeds entirely. An empty seeds key
fails even with a valid endpoint. A failed connection never selects a
different route. Whistle rejects Gateway.

## Reproduction and limits

```sh
go generate ./server/internal/config
(cd formal && lake build && lake env lean -DwarningAsError=true Verify.lean)
scripts/check-environment.sh
go test -race ./server/...
```

The [audit](../scripts/verify-configuration.lean) checks ten theorem
signatures and transitive assumptions. CI replays the module, regenerates
176 rows and compares the checked-in vectors. Each product runs all 16
rule and slot pairs and its 80 mode, seeds and endpoint combinations.
The Go comparison also checks the selected IDs, origins and endpoint.
The reference check covers schema metadata, Dockerfile defaults and
Compose setting names where present.

The model assumes a stable snapshot and correct classification by the
parser. The proof covers one field and route selection. Go tests exercise
the concrete parsers, product scopes and validators. File contents, SDK
behavior, authentication, operating system effects and network availability
are outside the proof. Use the repository integration checks for live Hitch.
