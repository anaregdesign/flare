# Application authentication

[Flashlight #139](https://github.com/anaregdesign/flashlight/issues/139),
[Searchlight #14](https://github.com/anaregdesign/searchlight/issues/14) and
[Whistle #41](https://github.com/anaregdesign/whistle/issues/41) define this contract.

## Scope

These rules cover incoming ConnectRPC calls and enabled `/metrics` endpoints,
including background listeners. They also apply to a host mounting a Handler.
Keep client private keys at the calling application. Verify the Server name
and certificate against the intended trust roots.

## Glossary

| ID | Term | Meaning | Used by |
| --- | --- | --- | --- |
| AT01 | mTLS | TLS with both Server and client certificate verification. | AUTH-01 |
| AT02 | Verified leaf | The client certificate at the start of a verified chain supplied by the TLS stack. | AUTH-01 |
| AT03 | URI SAN | A uniform resource identifier in the leaf's subject alternative names. | AUTH-01 |
| AT04 | Application identity | The single usable URI SAN represented by the parsed URI string. | AUTH-01, AUTH-02 |
| AT05 | Grant | Explicit permission for an identity to use an operation on a resource. | AUTH-02, AUTH-03 |

## Requirements

**AUTH-01** Use TLS 1.3 or later. Require a verified leaf with exactly one
URI SAN. Its parsed URI must be absolute with a nonempty hostname and no
user information, wildcard, query or fragment. Reject a wildcard even in
the decoded path. Other SAN types supply no identity. Two URI entries fail
even if identical. Never select by grant order or use the common name,
loopback address, forwarded headers or bearer tokens as a fallback.

**AUTH-02** Use exact string equality with configured grants. Require URI
strings in the form produced by Go's `net/url` parser and `URL.String`.
No pattern, path prefix or role inference is supported. Check metrics grants
independently. Omitting them permits no scrape. TLS may fail before HTTP.
For a supported request reaching the identity check, missing identity yields
`unauthenticated` (401). A valid identity denied by a grant check yields
`permission_denied` (403). A disabled endpoint may be absent.

**AUTH-03** The application authenticates its users and authorizes their
business actions before using its own credentials. The trusted host binds
the caller in Direct mode. Preserve resource and operator restrictions.
Do not accept a caller identity directly from a user. The product does
not maintain a shared user directory or evaluate business policies.

## Accepted and rejected examples

For the grant `spiffe://example.org/app` on one operation, evaluate these
inputs at the access check. A successful check still requires a valid request.

| Verified leaf | URI SAN entries | Result |
| --- | --- | --- |
| Yes | `spiffe://example.org/app` | Allow |
| Yes | `spiffe://example.org/other` | Deny this operation |
| Yes | None, or both URIs above | No identity |
| Yes | `spiffe://example.org/*` | No identity |
| No | Matching URI in a header | No identity |

## Verification

The [model](../formal/Authentication.lean) receives a chain classification
and a list containing one optional string per URI SAN. Invalid entries
keep their position. The [audit](../scripts/verify-authentication.lean)
checks signatures and axiom dependencies. The [verification record](verification.md)
separates the proof from parser, transport and live tests.

## Migration

Use the product prefix on `TLS_CERT_FILE`, `TLS_KEY_FILE` and
`TLS_CLIENT_CA_FILE`. Issue a separate certificate to the scraper and put
its URI in `TLS_METRICS_CLIENT_URIS` as a JSON array. See the
[configuration reference](configuration.md) for command scope and required
grants. Exercise a permitted call, a rejected call and a scrape before
routing traffic. Keep previous binaries, credentials and configuration
together for rollback. The [product contract](specification.md#migration)
describes probe access and changes to each SDK. Outgoing Hitch and Push
authentication are separate.
