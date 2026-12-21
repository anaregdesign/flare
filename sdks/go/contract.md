# Go SDK contract

Shared by [Flashlight #133](https://github.com/anaregdesign/flashlight/issues/133), [Searchlight #8](https://github.com/anaregdesign/searchlight/issues/8) and [Whistle #35](https://github.com/anaregdesign/whistle/issues/35). Each product retains its own Client API and storage rules. Here Direct describes how the application calls a product. Hitch Direct describes how a product calls Hitch.

## Glossary

| ID | Term | Meaning | Used in |
| --- | --- | --- | --- |
| GT01 | Client | A caller's `*sdk.Client` with one fixed route for the product API. | GO-01, GO-02 |
| GT02 | Direct | The route that runs the product in the calling process. The separate term Hitch Direct refers to storage access. | GO-01, GO-02 |
| GT03 | Remote | The route that reaches the product over ConnectRPC. | GO-01, GO-03 |
| GT04 | Runtime | A Direct instance configured by a trusted host. | GO-02, GO-04 |
| GT05 | Server | The process hosting the product for Remote callers. | GO-01, GO-03 |
| GT06 | Handler | The mountable adapter for a product's ConnectRPC service. | GO-03 |
| GT07 | grant | The operations and resources allowed for an authenticated caller. | GO-02, GO-05 |
| GT08 | submission | One logical write passed for execution, independent of internal storage retries. | GO-02, GO-05 |
| GT09 | unknown outcome | A submission whose effect the caller cannot determine from its reply. | GO-02, GO-05 |
| GT10 | worker | An explicitly started background task performing product operations. | GO-04 |
| GT11 | trace | An ordered sequence of calls and observations for one identifier. | GO-05 |
| GT12 | presence | A document or a saved Whistle publication decision exists for the identifier. | GO-05 |
| GT13 | route | A choice of execution path between the Client and the product. | GO-01 |
| GT14 | trusted host | Code authorized to supply configuration and bind identities for Direct use. | GO-02 |
| GT15 | Hitch | The shared storage service reached by the product through the public Hitch SDK. | GO-01, GO-04 |
| GT16 | module | A separately versioned Go dependency with its own `go.mod`. | GO-01, GO-06 |
| GT17 | caller | The identity bound to a Client. | GO-02, GO-05 |
| GT18 | fresh identifier | An unused name that starts with no document or saved decision. | GO-05 |
| GT19 | status | One observed result category, independent of the message text. | GO-05 |
| GT20 | reconciliation | Resolving a possible unknown outcome with the checks defined by the product. | GO-02 |
| GT21 | ConnectRPC | The protocol used by Remote for product calls. | GO-03 |
| GT22 | Protobuf | The message and service definitions shared by callers and the Server. | GO-03, GO-06 |

## GO-01 Select the route once

Whistle binds one explicit [Namespace](../../docs/namespace.md) on the Client. Use the same Namespace for reconciliation, settlement and pagination.

The common module `sdks/go` supports Remote via the existing Client constructors. It has no dependency on Hitch, the Server or the Direct module. The separate module `sdks/go/direct` uses the common module and Hitch SDK. Neither module imports the Server. A failed call never switches route. This choice is independent of the connection to Hitch.

## GO-02 Bind the caller

A trusted host calls `direct.Open(ctx, config)` and then `Runtime.NewClient` with the caller's identity or credential. Client construction takes explicit inputs. Direct invokes the product without an HTTP round trip to itself. Bind the caller to its grant. Never accept an identity asserted by an untrusted request.

For the same state, grant and inputs, retain product validation, limits, results and error categories across routes. Reject a malformed write from an authorized caller and a valid write outside its grant without a submission. Treat a missing write reply as a possible unknown outcome. Never turn it into a fresh submission automatically. Use the product's reconciliation procedure.

## GO-03 Mount the service

`Runtime.Handler` returns a service path and an `http.Handler`. The Handler serves the existing Protobuf methods over ConnectRPC and delegates to the same implementation used by Direct. The Server manages the listener and shutdown. The [hosting package](../../docs/hosting.md) checks product trust. Direct manages grants, admission and metrics. Mounting the Handler alone exposes no metrics or health checks. Existing Remote and Node callers retain their service paths.

## GO-04 Own the lifecycle

Opening a Runtime and creating a Client start no listener or product worker. The host starts each required worker explicitly, cancels its context on shutdown and waits for it to stop. Stop admitting calls and drain work before releasing resources. Call `Runtime.Close` and close any borrowed Hitch connection at its owner. The hosting package checks worker status and storage health together. Drain the Server before closing the Runtime. Follow the product instructions for initialization and recovery.

## GO-05 Check behavior

The [Lean model](../../formal/ClientParity.lean) projects one trace onto presence, status and submission count. It assumes a fresh identifier, a single writer, no expiration or competing changes, and the same resolved grant on both routes.

| Claim in `ClientParity` | Scope |
| --- | --- |
| `boundary`, `parity` | The abstract reply conversion preserves status and final state for every finite trace. |
| `rejection`, `accepted` | Malformed and denied writes preserve state. An acknowledged write can be read on either route. |
| `submissions`, `reconcile` | A lost reply leaves one submission. A read of the fresh identifier distinguishes the two modeled outcomes. |
| `knowledge` | Whenever the caller can infer presence or absence from the replies, the inference matches the final state. |

The [audit and generator](../../scripts/verify-client-parity.lean) emits two six-step traces with opposite starting routes. The Go test `checkRouteParity` calls the public Client. Each trace rejects a malformed write, reads a missing identifier, writes successfully, reads on the opposite route, rejects another malformed write and reads again. The expected statuses are `invalid_argument`, `not_found`, `ok`, `ok`, `invalid_argument`, `ok`.

The model classifies calls after authentication and validation. It does not prove those checks, Go code, transport behavior or storage durability. The shared traces do not inject lost replies or denied calls. Product tests supply additional coverage. The single writer assumption matters when interpreting a read after an unknown outcome.

## GO-06 Publish in dependency order

Check each module independently. Publish the common module, then the Direct module, then the Server. Verify a clean consumer of each tag and the published Server image. Existing Protobuf paths and stored data retain their formats.
