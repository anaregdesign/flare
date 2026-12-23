# Whistle verification record

## Scope

Read the [service contract](specification.md) and [application identity rules](authentication.md)
with the evidence at the same revision.

The [Push Continue contract](push-continue.md#verification) tracks
WH-CONT-01 through WH-CONT-04 for [#58](https://github.com/anaregdesign/whistle/issues/58).
The comparison uses real HTTP and a guarded in-memory Store.
Separate live tests exercise the Server and hosted workers with Hitch.

## Requirements and evidence

| Requirements | Lean or structural check | Executable evidence |
| --- | --- | --- |
| WH-CONT-01 to WH-CONT-04 | [PushContinue](../formal/PushContinue.lean) covers checkpoint monotonicity, leases, bounded failures and settled prefixes. | [Proof and test mapping](push-continue.md#verification) and [HTTP comparison](../sdks/go/direct/internal/broker/continue_differential_test.go) |
| WH-CAP-01 to WH-CAP-03 | [Scale](../formal/Scale.lean) models registration, cutover and ownership. | [Go vectors](../scripts/check-hosting.sh) |
| WH-RUN-01 to WH-RUN-03 | [Scale](../formal/Scale.lean) models registration, cutover and ownership. | [Go vectors](../scripts/check-hosting.sh) |
| WH-MANY-01 to WH-MANY-04 | [Receiver](../formal/Receiver.lean) models capacity, frame decisions and parked progress. | [Go vectors](../scripts/check-hosting.sh), [Hitch integration](../server/integration/hitch_test.go) |
| WH-HO-01 to WH-HO-04 | [Handoff](../formal/Handoff.lean) models quiescence, stale release, recovery and acquisition Tick decisions. | [Go vectors](../scripts/check-hosting.sh) and [live integration](../server/integration/hitch_test.go) |
| WH-NS-01 to WH-NS-05 | [Namespace](../formal/Namespace.lean) models exact names, injectivity, routing, origin checks and guarded initialization. | [Go vectors](../scripts/check-hosting.sh), [Node.js vectors](../sdks/node/test/lean.mjs), [Hitch isolation](../server/integration/namespace_test.go) |
| WH-EVT-01 to WH-EVT-06 | [Hosting](../formal/Hosting.lean) models per-prefix hints, Push admission, observation reuse and storage readiness. | [Shared worker checks](#shared-worker-progress), [worker and replica checks](#hosting-whistle) |
| WH-HOST-01 to WH-HOST-06 | [Hosting](../formal/Hosting.lean) models configuration, trust, admission and worker transitions. | [Hosting checks](../scripts/check-hosting.sh) and [live integration](#hosting-whistle) |
| GO-01 to GO-06 | [ClientParity](../formal/ClientParity.lean) models selected traces. | [Client checks](../scripts/check-client-parity.sh) and live calls |
| CFG-01 to CFG-07 | [Configuration](../formal/Configuration.lean) classifies settings and routes. | [Loader checks](../scripts/check-environment.sh) |
| AUTH-01 | [Authentication](../formal/Authentication.lean) proves `exact`, `unauthenticated`, `ambiguous` and `header_independent`. | [TestAuthenticationVectors](../sdks/go/direct/internal/identity/identity_contract_test.go) |
| AUTH-02 | `allowed_iff` and `closed` characterize membership and empty grants. | [Live TLS checks](../scripts/check-hitch.sh) |
| AUTH-03 | `direct_parity` compares decisions given the same identity and grant. | [Direct and Remote calls](../server/integration) |
| MET-01 to MET-04 and OPS-01 to OPS-02 | [ServiceOperations](../formal/ServiceOperations.lean) models the vocabulary and probe outcomes. [HP-01 to HP-04](prometheus.md#health-probes) include 60 Lean cases and separate lifecycle tests. | [Scrape and probe checks](../scripts/check-operations.sh) |
| [Authentication](../formal/Authentication.lean) | `exact`, `unauthenticated`, `ambiguous`, `header_independent`, `allowed_iff`, `closed`, `direct_parity` | Identity and grant decisions given parsed names and a chain classification. |
| DOC-01 | Check the service and verification sections in order. | [Document checks](../scripts/check-specification.py) |
| DOC-02 | Check requirement links, IDs and missing sections. | [CI](../.github/workflows/ci.yml) |
| DOC-03 | Check README sections and links to the shared contracts. | [README](../README.md) |

## Verification commands

Run from the repository root with the pinned Lean and Go toolchains.
The live fixture also needs Docker.

```sh
(cd formal && lake build && lake env lean -DwarningAsError=true Verify.lean)
scripts/check-client-parity.sh server/integration
scripts/check-environment.sh
scripts/check-operations.sh
scripts/check-authentication.sh
scripts/check-hosting.sh
scripts/check-modules.sh
scripts/check-hosting-consumer.sh
scripts/check-differential.sh
scripts/check-hitch.sh
WHISTLE_TEST_DIRECT=1 scripts/check-hitch.sh
```

## Verification boundary

- **Proven** — The listed decision rules hold for the modeled inputs. The [authentication audit](../scripts/verify-authentication.lean) checks theorem types and assumptions.
- **Tested** — Go evaluates 21 identity vectors from Lean and additional malformed URI cases. Live calls exercise the TLS listener, grants and metrics.
- **Assumed** — The TLS stack verifies the chain, Go parses certificate fields, the operator provisions the intended trust roots and the Direct host authenticates the caller.
- **Unverified** — The Lean model does not prove TLS, URI parsing, the complete Go implementation, application policy or deployment correctness.

## Product evidence

### Shared worker progress

[Whistle #62](https://github.com/anaregdesign/whistle/issues/62) implements
CAR-WORK-03 and Whistle-owned CAR-WORK-05 for
[anaregdesign/carabiner#23](https://github.com/anaregdesign/carabiner/issues/23).
The regression baseline is `715ec5e23eae008a7a99a7056c8a1243820ebaf6`
(Server v0.16.0). Before the fix, `TestPushSharedWorkerProgress` observed
2 and 8 blocked sends with W=2 and W=8, with no woken peer progress.
`TestMaintenancePrefixReadBudget` observed one unnecessary scan of each
of the seven other prefixes at a scheduled publication's +250 ms deadline.

| Level | Evidence and boundary |
| --- | --- |
| L0 | Direct and hosting suites exercise existing delivery, flow control, retries, history and shutdown behavior. |
| L1 | `push_boundaries`, `push_restore`, `ack_independent`, `reusable_exact` and the generated comparison check admission/refusal, release and read-reuse boundaries. `TestPushPermitRefusalChecksSettlement` verifies no history on refusal and remote settled-prefix ACK. |
| L2 | `push_spare`, `push_refused`, `hint_selected`, `hint_independent`, `prefix_no_postponement`, `prefix_bounded` and `rotation_bounded` cover the modeled invariants. `TestPushSharedWorkerProgress` uses real broker Steps, 1/2/8 Workers, queue capacity 1, two synthetic 8 MiB Receivers, blocked sends, actual bind/ACK/retry work and synthetic TTL/index peers. |
| L3 | `scripts/check-hosting.sh` regenerates and compares 280 worker cases plus the existing 128 maintenance-delay cases. `TestPushRemoteReadBudget` separately counts two Gets on each unchanged remote-active check, one Get on remote completion and one native ACK. `TestPushCursorConflictDiscardsObservation` requires a fresh cursor after a conflict. |
| L4 | `TestPushPermitFailureRecovery`, existing settlement/fencing/receiver tests and maintenance recovery tests exercise timeout, cancellation, conflict, unknown results, restart, reassignment, lost/remote/racing hints and rollback. Full module race checks and three-Store standalone, Direct/Remote, scale and managed integration passed before publication. |

`TestMaintenancePrefixReadBudget` independently counts actual Store calls:
56 Scans in 30.001 s including startup for one idle broker without metrics.
The separate +250 ms case has zero early publications, one at equality,
one additional `schedule/` Scan and no additional other-prefix Scan. Equally
due checks rotate, and every maintenance Scan requests at most 32 rows.
`TestSamplerRequiresMountedMetrics` uses four idle scopes for 30.001 s:
worker-only with copied grants adds zero sampler Gets or Inspects; mounting
the handler adds 18 Gets, 9 sampler Inspects (plus 4 Receiver startup Inspects)
and 3 dead-letter Scans. Ticks are exercised separately in their owning tests.

`TestSharedConcurrentBytes` keeps the issue's **synthetic** two-Receiver,
2 MiB Push and 16 MiB index example separate: registration fits at 32 MiB,
but a concurrent index waits at 34 MiB minus one byte and runs at 34 MiB.
The progress fixture additionally budgets provisional external TTL (17 MiB)
and managed index (20 MiB) task declarations. It does not execute Flashlight
or prove Document deletion; cross-product qualification belongs to Carabiner.

**Proven:** the named Lean decision predicates and arithmetic invariants.
**Tested:** the named Go Steps, actual Store-call counts, concurrency and
failure fixtures when the recorded qualification commands pass.
**Assumed:** fair Camp admission, adequate bytes/other slots, terminating
callbacks, responsive storage and Hitch token fencing.
**Unverified:** production latency/memory, fleet-wide savings and untested
cross-product interleavings. An abstract scheduling proof is not evidence
that a hidden goroutine disappeared.

Pre-publication qualification also passed the full module gate, external
hosting consumer, Buf lint/format/generated-binding comparison, all owning
contract comparison scripts, Node.js Lean comparisons, broker benchmark
smoke, Lean kernel replay and the 21-module, 1,666-declaration axiom audit.
The source-built Server image passed the live fixture and both CI workload
smoke cases (4 events without dead-letter pairs, 8 events with 4 backlog
partitions). Live runs used the fixture's explicit subnet option because
the shared Docker daemon had exhausted its default address pools; no shared
networks were removed. The immutable source revision and release workflow
results are recorded on the tracking issue.

The production ownership inventory is: maintenance and delivery heads each
charge one Worker and 2 MiB; opted-in Ticks use the same charge; queue sampling
charges one Control and 1 MiB; the single multiplexed Receiver charges one
Receiver and 8 MiB. Its quiescence watcher, assignment watcher and selected
receive helper are joined under that reservation. Direct's dedicated pool
runner belongs to standalone lifecycle; `context.AfterFunc` hooks only
propagate cancellation. Foreground RPC polling, readiness, startup validation,
shutdown handoff and Hitch-owned protocol recovery are separate lifecycle
owners, not autonomous product loops.

### Registration, cutover and allocation

The [configuration and allocation contract](scaling.md) uses
[Scale](../formal/Scale.lean). [CI](../scripts/check-hosting.sh) regenerates
200 scale decisions, five shutdown budgets and six partition boundaries, checks them against Go
and runs the following race tests. The TypeScript SDK consumes the same
partition boundaries on Node.js and Bun.

| Requirement | Proven rule | Tested behavior |
| --- | --- | --- |
| WH-CAP-01 | `quota`, `large`, `partition_range` | `TestScaleConfiguration` compares standalone and hosted file loading. `TestScaleRegistration` checks 33 Namespaces and 129, 257 and 4,096 partition pairs. `TestScaleHitch` checks each of 834 positions in both configurations with 8 MiB retention. `TestScalePartition` checks both origin and delivery. |
| WH-CAP-02 | `exact`, `oversized` | `TestScaleRegistration` exercises exact and insufficient budgets. `TestManagedHitch` edits an unrelated Topic with active replicas. |
| WH-CAP-03 | `preserved`, `pending` | `TestScaleCutover` rejects pending schedules, retained bodies, unmatched offsets, stale writes and mixed revisions. `TestManagedHitch` verifies expansion, saved publication and receipt replay. |
| WH-RUN-01 | `selected`, `slot_roundtrip`, `slot_unique` | `TestScaleWireOrder` checks one-to-one membership through 8,194 positions. `TestManagedHitch` exercises a managed roster with live Pull and retrying Push. |
| WH-RUN-02 | `standby`, `unchanged`, `stale`, `bounded_cleanup` | `TestScaleDeadline` checks the original nine-second budget at five join times. `TestScaleAllocation` covers empty allocation, replacement and batched handoff. Handoff and receiver tests check uncertain outcomes and replays. |
| WH-RUN-03 | `independent` and the Flow invariants | `TestScaleFlowContention` races 16 reservations for four shared permits. Receiver tests distinguish invalid configuration from retryable pressure. |

The [live operator fixture](../server/integration/scale_test.go) runs from
`WHISTLE_TEST_DIRECT=1 scripts/check-hitch.sh` in a separate test invocation.
The optional [scale fixture](../sdks/go/direct/scale_live_test.go) requires
nine pre-positioned Store leaders and coordinator credentials. Record
HTTP starts, sampled heap, goroutines and time to first acknowledged Pull
separately from time to all observed epochs. Shutdown timeouts remain
visible until expiry is checked. See [#54](https://github.com/anaregdesign/whistle/issues/54)
for release-specific evidence.

**Assumed** properties include authorized snapshots, exclusive cutover, durable
Hitch transaction guards and eventual resource availability. **Unverified**
properties include service-level latency, real memory consumption at arbitrary
scale, all possible crash interleavings and correctness of operator discovery.

### Event-driven delivery

[WH-MANY-01 through WH-MANY-04](receiver.md) use the [Receiver
model](../formal/Receiver.lean). The [generator](../scripts/verify-receiver.lean)
enumerates seven membership sizes and sixteen combinations of index, frame kind
and active work. CI compares the 23 vectors with the production Go decisions.

| ID | Proven in Lean | Tested in Go | Assumed | Unverified by the model |
| --- | --- | --- | --- | --- |
| WH-MANY-01 | `exact`, `capacity` and `Scale.independent` characterize membership and the route budget. | `TestReceiverVectors` checks the limits. `TestReceiverInvalidPlan` injects errors on open and receive. `TestNamespaceReceiver` runs 40 scopes across ten Namespaces on one receiver and one worker. | Complete scope registration | Memory cost of the largest configuration |
| WH-MANY-02 | `bind_iff` requires a data frame for an idle member. | `TestNamespaceReceiver` checks 30 idle seconds without another set open or Inspect, then injects data. `TestHitch` and `TestDirectHitch` exercise live delivery. | Hitch publishes committed data and wakes eligible members. | Network latency and Store fairness |
| WH-MANY-03 | `returned`, `parked_until_resume`, `parked_free`, `spare` and `bytes` bound the modeled credits. `independent` preserves unrelated member states. | `TestNamespaceReceiver` holds ten Pull heads, verifies payload removal and resumes each after physical ACK. `TestReceiverBlockedBind` stalls storage for one member and checks another can finish with a spare worker or wait and drop its queued body on shutdown. | The SDK enforces aggregate credit and drops payloads after park. | Process memory, wire encoding and runtime scheduling |
| WH-MANY-04 | `blocked` yields park, release or refresh for an occupied member. | `TestReceiverReplay` injects a bind failure and disconnect. `TestSubscriptionMember` checks the opening identity. `TestReceiveDoesNotExposeMalformedFrames` rejects invalid events. | The SDK joins readers on Close and resumes at durable Group progress. | Storage durability and crash timing |

### Assignment handoff

[WH-HO-01 through WH-HO-04](handoff.md) use the [Handoff
model](../formal/Handoff.lean) and [72 vectors](../scripts/verify-handoff.lean).
The generator enumerates the release request guard after join for all
budget and owner combinations at epochs 0, 1, 2 and the unsigned 64-bit
maximum. It also compares the acquisition hint with every pair of those
epochs, enabled and disabled. Another 24 vectors cover all combinations
of retry number, remaining budget, transient failure and matching ownership.

| ID | Proven in Lean | Tested in Go | Assumed | Unverified by the model |
| --- | --- | --- | --- | --- |
| WH-HO-01 | `drained` requires sealed admission and zero active Steps after any release request in the modeled run. | `TestHandoffLifecycle` and `TestDedicatedTimeout` check early rejection, cancellation, join, bounded cleanup and repeated calls. | Camp joins admitted Steps. | Uncooperative I/O |
| WH-HO-02 | `exact`, `stale`, `retry_exact`, `retry_committed` and `unchanged` characterize requests and preserve the modeled native offset, settled prefix and attempt. | `TestHandoffVectors`, `TestHandoffUnconfirmed`, `TestHandoffRetry` and `TestTransportUsesOneHeadAndPreservesOwner` check identity, ambiguity and the SDK call. | Hitch serializes conditional release within one scope, generation, principal and incarnation. | Storage durability and network partitions |
| WH-HO-03 | `fencedOpen` rules out a matching old epoch after release. `takeover` characterizes lease availability after commit or expiry. | `TestFencedTransport` checks recovery without a hard retry delay. `TestHitch` and `TestDirectHitch` require a new acquisition Tick within 12 seconds of restart readiness while preserving a pending Pull until expiry. A competing worker also starts before shutdown in the Direct test. | Store availability, scheduling fairness and remaining epoch capacity | End-to-end latency and infinite executions |
| WH-HO-04 | `trigger` and `coalesce` characterize monotone hint selection. | `TestAcquisitionTick`, `TestAssignmentConfiguration`, `TestReceiveSkipsEmptyFrames` and live Push check inputs, bytes and recovery. | An admitted publication follows the ordinary delivery rules. | Application reconciliation and external effects |

### Namespace

[WH-NS-01 through WH-NS-05](namespace.md) have eight Lean theorems for
ASCII syntax, mapping, origin checks and guarded creation or restart.
[The generator](../scripts/verify-namespace.lean) emits 17 name decisions,
32 manifest cases and eight settlement outcomes. The Go tests compare all
57 cases. Node.js checks the 17 name decisions. The [broker tests](../sdks/go/direct/internal/broker/namespace_test.go)
force a lost manifest reply during concurrent startup, exercise token
isolation and drive ten Namespaces with one receiver, control and worker.
The [three-Store tests](../server/integration/namespace_test.go) reject
cross-Namespace ACKs while two matching producer IDs are active. The
hosted run limits the queue, worker and stream capacities to one. These
tests assume exclusive coordinator writes, linearizable guards and eventual
storage progress. They do not prove the Go scheduler, wire mapping, randomness
or any finite latency under failures.


The [contract](specification.md) is modeled by seventeen Lean 4.36.0 modules.
Run from the repository root with the pinned Lean toolchain.

```sh
cd formal
lake build
for module in Publication Dispatch Recovery Transport Whistle Schedule DeliveryPolicy Flow Settlement PushContinue History Sdk ClientParity Configuration ServiceOperations Authentication Hosting; do
  lake env leanchecker "$module" || exit 1
done
lake env lean -DwarningAsError=true Verify.lean
cd ..
scripts/check-client-parity.sh server/integration
scripts/check-differential.sh
scripts/check-environment.sh
scripts/check-operations.sh
scripts/check-authentication.sh
scripts/check-hosting.sh
```

[Verify.lean](../formal/Verify.lean) checks transitive dependencies of
theorems in all sixteen modules, including private and generated declarations.
Only Lean's standard `propext`, `Quot.sound` and `Classical.choice` are
allowed. The declaration count includes generated helper proofs. An explicit
inventory also requires the eight Push settlement results in Settlement.

| Module | Core results | Scope |
| --- | --- | --- |
| [Publication](../formal/Publication.lean) | `never_twice_in_window`, `collection_time_independent`, `unique_ids`, `retained_through_retries` | For every serialized sequence in a fixed bucket, acceptance times for the same producer key are separated by at least seven days. Retry does not slide expiry. A stale collector cannot delete a replacement. The obligation list is proof history only. |
| [Dispatch](../formal/Dispatch.lean) | `trace_safe`, `deadline`, `last_failure`, `terminal_immutable` | One cycle. Reservation numbers are contiguous, only an authorized outcome can close an attempt, expiry wins at equality, and the fifth failure settles as dead. |
| [Recovery](../formal/Recovery.lean) | `coexist`, `pinned_trace`, `one_decision`, `handoff`, `bounded_trace`, `gc_only_resolved`, `retained_after_resolution` | Multiple entries coexist. Redrive or discard decides each open cycle at most once. The audit trail is append-only until logical GC. Unresolved payload and origin survive. A private obligation remains queued until receipt. |
| [Transport](../formal/Transport.lean) | `only_settled_head_advances`, `resume_cleanup`, `last_ack_window`, `trace_safe`, `group_isolation` | Native single-event Hitch assignment, replay, lease expiry, cleanup and cursor safety on a protected, unfiltered log. |
| [Whistle](../formal/Whistle.lean) | `aligned_trace`, `retirement_requires_evidence`, `no_resurrection`, `lost_reply`, `replacement_isolation`, `cleanup_lag` | Connects the dispatch and lifecycle projections at the guarded KV decision. With a matching physical head, retirement requires success or a held entry with five failures. A settled offset cannot reopen after history GC. |
| [Schedule](../formal/Schedule.lean) | `lookup_rollback`, `release_iff`, `expiry_wins`, `release_final`, `terminal_safe` | A live producer slot survives retries. Pending work can be released once. Cancellation and expiry cannot produce a new obligation. |
| [DeliveryPolicy](../formal/DeliveryPolicy.lean) | `delay_bounds`, `retry_window`, `ttl_priority`, `extension_trace`, `stale_index`, `push_windows` | Arbitrary bounded policy, saved due time, exclusive TTL, receipt-bound extensions and distinct HTTP and settlement deadlines. |
| [Flow](../formal/Flow.lean) | `trace_safe`, `one_release`, `expired_blocks`, `committed_control`, `stale_revision` | Serialized reservations across lanes, pause commands with bounded replay and exact active identities. |
| [Settlement](../formal/Settlement.lean) | `trace`, `policy_agrees`, `expiry_before_retry`, `live_retry_waits`, `physical_ack_requires_evidence`, `within_poll_budget`, `no_blind_retry` | Arbitrary attempt budget. Closes match openings, message expiry wins before the retry due time and at closure, and physical progress requires evidence. Pull submissions respect the original budget. |
| [Settlement, Push](../formal/Settlement.lean) | `push_rechecked`, `push_only_conflict_retries`, `push_cutoff`, `push_unknown_stops`, `push_conflicts_preserve`, `push_success_window`, `push_safe`, `push_ninth_submission` | Every submission retains the observed Push outcome. A finite sequence of confirmed conflicts permits another guarded decision while eligible. Cancellation and expiry prevent new submissions. Both possible durable outcomes of an uncertain Apply preserve the attempt invariant. |
| [History](../formal/History.lean) | `visible_before_expiry`, `expiry_survives_rollback`, `collected_stays_missing`, `consecutive_revisions`, `complete_page`, `purge_cannot_end_continuation` | A guarded removal carries the first observation of history expiry across conflict retries. The scan through the pinned revision must be complete up to the lookahead before byte fitting. |
| [Sdk](../formal/Sdk.lean) | `pull_iff`, `unique_binding`, `push_iff`, `disjoint`, `policy_push` | NODE-2 and NODE-3. A nonempty Pull reply binds a receipt to one route, consumer and attempt identity. Pull and Push deadline windows are disjoint. A bounded lease with dispatch at or after reservation, release by reservation and a positive timeout yields a valid Push window. |
| [ClientParity](../formal/ClientParity.lean) | `parity`, `rejection`, `accepted`, `submissions`, `reconcile`, `knowledge` | See the [scope and assumptions](../sdks/go/contract.md#go-05-check-behavior). |
| [Configuration](../formal/Configuration.lean) | `required_iff`, `missing_required`, `forbidden_iff`, `invalid_rejected`, `default_iff`, `direct_iff`, `gateway_iff`, `unsupported`, `deterministic`, `isolated` | [CFG-01 through CFG-07](environment.md) on classified inputs, with the `directOnly` profile for Whistle. |
| [ServiceOperations](../formal/ServiceOperations.lean) | `distinct`, `complete`, `counters`, `histogram`, `handler_labels`, `admission_labels`, `live`, `ready`, `isolated`, `draining`, `noOverlap`, `expired`, `late` | [MET-01 through MET-03 and OPS-01](prometheus.md) cover six RPC families and probe status given health and drain inputs. |

## Hosting Whistle

[Issue #43](https://github.com/anaregdesign/whistle/issues/43) extends
[the v0.8.0 baseline](https://github.com/anaregdesign/whistle/commit/168f16703ac759bf9cae01e86f7db00f64bbd527).
Use the [hosting contract](hosting.md) with the tested checkout. Record
`git rev-parse HEAD` with the command results. The [hosting audit](../scripts/verify-hosting.lean)
checks 17 theorem signatures and their assumptions. The comparison checks
32 settings combinations, eight chain classifications, eight capacity
boundaries, 128 maintenance decisions and 17 lifecycle observations over
three traces. [Issue #45](https://github.com/anaregdesign/whistle/issues/45)
adds separate replica roles and replaces the one-second idle scan in
[23137a0](https://github.com/anaregdesign/whistle/commit/23137a0208d66f768022438f8cea3acab230632e).
The maintenance cases enumerate two hints from absence, past, due, near,
recovery boundaries, above the limit and the maximum signed timestamp,
in both idle and busy states. The lifecycle traces check both probes.

| ID | Proven in Lean | Tested in Go | Assumed | Unverified by the model |
| --- | --- | --- | --- | --- |
| WH-HOST-01 | `Hosting.scope` selects the serving certificate only for the standalone Server. | `TestHostingScope`, `TestLoad` and `TestHostingConsumer` cover both loaders and absent settings. | Stable lookup and readable files | File parsing and rotation |
| WH-HOST-02 | `Hosting.direct_only` characterizes classified route inputs. | `TestConfigurationVectors`, `TestSeedGrammar`, `TestPrepare`, `TestAmbiguousJSON` and both live fixtures exercise routing and policy. | Correct bootstrap policy and coordinator | Cluster availability and policy parsing |
| WH-HOST-03 | `Hosting.trust` requires modern TLS, verified client, product trust and one valid URI. | `TestHostingTrust` uses two client issuers. `TestDirectHitch` checks all 16 routes, failed publication with an otherwise authorized URI from a foreign issuer and denied scrape. | TLS and URI parsing | Cryptographic verification and application policy |
| WH-HOST-04 | `Hosting.bounded` and `Hosting.pressure` give slot bounds and independent capacity examples. | `TestHostingPools`, `TestPullPressurePreservesSettlementAndOperatorAdmission`, `TestSharedAdmission` and [32 concurrent long polls](../server/integration/hosting_test.go) exercise rejection, Ack, operator replay and cancellation. | Independent pools and eventual return of canceled handlers | Fair scheduling and latency |
| WH-HOST-05 | `Hosting.readiness` and `Hosting.progress` require the same active run and timely success, and exhibit a ready state. | `TestHostingLifecycle`, `TestReadyAcrossWorkerChanges` and `TestProbeContract` cover worker failure, duplicate start and stale pings. | Correct clock and storage observations | Worker progress and detection of stalled delivery |
| WH-HOST-06 | `Hosting.preserved`, `Hosting.after_drain` and `Hosting.closed` preclude restart after drain or close. `ClientParity.reconcile` covers the fresh producer ID model. | `TestDrainAndConcurrentClose`, `TestWorkerLifecycle`, `TestNoFallbackAfterUnknown` and the external host exercise cleanup before serving, interrupted Pull, manifest reuse and producer ID lookup after a discarded Publish reply. | Storage durability and cooperative cancellation | Process crashes, blocked external I/O and third-party effects |
| WH-EVT-01 | `Hosting.coalesce`, `Hosting.deadline_reached`, `Hosting.recovery_bound` and `Hosting.no_postponement` give the minimum delay for positive Unix milliseconds and a nonincreasing recovery budget. | `TestMaintenanceVectors`, `TestMaintenanceDeadlines`, `TestMaintenanceRecovery` and `TestMaintenanceRollback` cover timers, concurrent writes, restart, unknown commit, failed scan and missing remote hints. | Monotonic timers, ordered durable indexes and eventual storage response | End-to-end latency and unbounded backlog |
| WH-EVT-02 | `Hosting.storage_readiness`, `Hosting.rpc_only` and `Hosting.drained_probes` distinguish worker and storage health and rule out readiness after drain. | `TestHostingLifecycle`, `TestStorageReady`, `TestProbeContract` and `TestDirectHitch` check cancellation, deadlines, independent workers and RPC-only Publish, Pull and Ack. | Host supervises at least one worker replica | Detection of failed remote workers from RPC readiness |
| WH-EVT-03 | `Hosting.trust` still requires product trust and the verified URI. | `TestManifest`, `TestManifestDigestMatchesHitch`, `TestSharedClientURIKeepsGrantsScoped` and `TestDirectHitch` check policy, application scope and settlement. | Consistent provisioning on every replica | Operator rollout and cluster isolation beyond configured grants |

The live [Server and external host](../server/integration/hitch_test.go)
each run against three disposable Stores. Both exercise scheduled delivery,
Push, Pull, Ack, restart and scrapes. With `WHISTLE_TEST_DIRECT=1` the
[consumer check](../scripts/check-hosting-consumer.sh) builds the suite in
a temporary external Go module using the checkout and `GOWORK=off`.
The [release job](../.github/workflows/release.yml) runs the separate
published-module check without replacements. After publishing, run
`WHISTLE_SERVER_VERSION=v0.15.0 scripts/check-hosting-consumer.sh` and
`WHISTLE_SERVER_VERSION=v0.15.0 WHISTLE_TEST_DIRECT=1 scripts/check-hitch.sh`.
Pre-release runs cannot establish that the tag or image is available.

## Server environment

[Issue #37](https://github.com/anaregdesign/whistle/issues/37) starts at
`332f202`. That Server accepted an implicit Store port and applied defaults
to empty settings. The [generated reference and provisioning guide](configuration.md#environment)
cover the new rules. The [Lean audit](../scripts/verify-configuration.lean)
checks the statements and emits the expected decisions. The proof assumes
that the host classifies values correctly and supplies a fixed snapshot.

The [loader tests](../server/internal/config/config_test.go) exercise omitted
and empty values, invalid inputs, Direct mode, the TLS pair, mounted files
and other products' settings. Run `go test -race ./server/internal/config`.
The two [live fixtures](../scripts/check-hitch.sh) below use three disposable
Stores to exercise file resolution and startup. These tests cover concrete
values and files. Lean does not model the filesystem, certificates, Docker
or Hitch availability.

## Prometheus vocabulary

[Issue #39](https://github.com/anaregdesign/whistle/issues/39) applies
[MET-01 through MET-04 and OPS-01](prometheus.md) to the Direct Runtime
and Server. The [operation audit](../scripts/verify-operations.lean) checks
thirteen theorem signatures and transitive assumptions. In `ServiceOperations`,
`distinct` and `complete` check the family inventory, `counters` and
`histogram` characterize types, and `handler_labels` and `admission_labels`
separate label sets. The `live` and `ready` proofs assume a supplied health
result and drain flag. The Go tests exercise the actual HTTP responses.

[The Connect tests](../sdks/go/direct/internal/connectapi/api_test.go)
compare an authenticated scrape to the Lean vocabulary in `TestMetricContract`,
pause a decoded handler in `TestHandlerInFlight` and check Direct rejection
with a full HTTP pool in `TestSharedAdmission`. The live fixtures parse all
six families after publishing. The [metrics guide](metrics.md) distinguishes bounded Namespace labels from shared RPC labels. Timing and sampled values depend on
the running process.

[TestProbeContract](../server/internal/health/health_test.go) compares path,
method, drain and dependency outcomes against Lean and checks headers and
empty bodies. `TestCheckLifecycle` and `TestDrainCancelsCheck` exercise
coalescing, expiry, cancellation, failed storage and recovery.

## Direct and Remote Go SDK

[Issue #35](https://github.com/anaregdesign/whistle/issues/35) tracks the
[shared contract](../sdks/go/contract.md). The base revision is `8b939fb`.
Both routes require `namespace` on all 16 RPCs using pb v0.7.0.

| Requirement | Verification |
| --- | --- |
| GO-01, GO-06 | The [module checks](../scripts/check-modules.sh) stage unpublished modules in dependency order and enforce client isolation. The [release workflow](../.github/workflows/release.yml) verifies released tags from a fresh module. |
| GO-02, GO-05 | [TestHitch and TestDirectHitch](../server/integration/hitch_test.go) exercise all methods, authenticated Push and recovery after a process or Runtime restart. Run `scripts/check-hitch.sh` and `WHISTLE_TEST_DIRECT=1 scripts/check-hitch.sh` separately. The latter [compares cross-route calls](../server/integration/direct_test.go) with two generated six-step traces on fresh scheduled producer IDs and checks a denied write. `TestNoFallbackAfterUnknown` counts submissions for injected unknown outcomes on both routes. [TestTypedNilLookup](../sdks/go/direct/runtime_test.go) reproduces an in-process GetEvent panic found during development and verifies that both typed nil lookup variants return invalid argument through Direct and Remote. |
| GO-03 | [TestSharedAdmission](../sdks/go/direct/internal/connectapi/api_test.go) fills the Pull pool over HTTP and verifies Direct cannot bypass it while ACK has reserved capacity. [TestNoFallbackAfterUnknown](../sdks/go/direct/runtime_test.go) checks that the Handler leaves probes and metrics to the host. |
| GO-04 | [TestWorkerLifecycle](../sdks/go/direct/runtime_test.go) checks explicit start, concurrent start rejection, cancellation, restart, shutdown during Pull and closed Runtime rejection. |

The [Lean audit](../scripts/verify-client-parity.lean) checks the seven
required claims, emits the trace expectations and rejects additional
assumptions. Go scheduling, Hitch durability, authorized deployment and
third-party Push effects remain outside the parity proof.

## Node.js SDK

- **NODE-1**. The [client tests](../sdks/node/test/client.test.mjs) check all
  RPC paths, field preservation, invalid JS inputs, errors, redirects and
  cancellation. The [package test](../sdks/node/test/package.sh) installs a
  tarball and compiles a fresh TypeScript consumer. [TestNode](../server/integration/node_test.go)
  runs the [16 RPCs](../sdks/node/test/hitch.mjs) against Whistle with three
  Hitch Stores. It uses a single attempt per cycle to check DLQ and redrive.
- **NODE-2 and NODE-3**. After `lake build`, the [comparison](../sdks/node/test/lean.mjs)
  runs [SdkVectors](../formal/SdkVectors.lean) to exercise 93 binary Pull replies
  and 73 JSON Push bodies. These include the same 72 combinations of release,
  expiry, lease and HTTP deadline in each mode. The runner supplies legal
  payloads and origin IDs. [Push tests](../sdks/node/test/push.test.mjs) check
  those fields and malformed encodings separately. Reproduce with the
  [SDK checks](../sdks/node/README.md#development).
- The Lean projection uses signed integer times and natural counters.
  It assumes well-formed wire values and compares public identity and token
  length. Token authenticity, current lease validity, TLS, Protobuf codecs
  and the TypeScript implementation are outside the proofs.

## Delivery and history conformance

Use the [contract glossary](specification.md#glossary) for the clock domains,
expiry boundaries and API names. The [differential check](../scripts/check-differential.sh)
generates 3,924 distinct traces from [Lean](../formal/Differential.lean).
The [Go test](../sdks/go/direct/internal/broker/differential_test.go) feeds those
inputs to the production Broker with a guarded in-memory Store under the
race detector. Missing, duplicate and mismatched cases fail CI. The runner
translates states and times to a common representation.

| Inputs | Comparison | Independent checks |
| --- | --- | --- |
| 220 [Continue traces](../sdks/go/direct/internal/broker/continue_differential_test.go) | Cross five prefixes with four statuses and eleven marker lists. Each of up to 34 HTTP requests in a trace checks the previous offer, then compares history outcome, attempt, checkpoint, counts, due time and settled prefix after restart. | [Broker tests](../sdks/go/direct/internal/broker/continue_test.go) cover unknown decisions, duplicate dispatch, TTL, pause and Redrive. [Hitch tests](../server/integration/hitch_test.go) include 33 continuations before a 204 under a two-failure budget. |
| 3,360 combinations of TTL, age, extension, completion and attempt budget | Lease deadline, phase, retry due time, settled prefix and active count after restart and sweep. Includes lost replies to committed Ack and Nack. | `Settlement.retry_reaches_ack` reaches a retry and success. [Settlement tests](../sdks/go/direct/internal/broker/lifecycle_test.go) race a matching saved Ack against the lease deadline and check payload guards. |
| 12 continuation reads around history expiry ([#24](https://github.com/anaregdesign/whistle/issues/24), [#25](https://github.com/anaregdesign/whistle/issues/25)) | The pinned revision is 4. A purge before or between short scans must yield a stale continuation. Otherwise compare count, last revision and presence of another page. | [History tests](../sdks/go/direct/internal/broker/history_expiry_test.go) cover a conflicting Apply, clock rollback, restart, competing sweep, another Subscription, saved decisions and a gap in live history. |
| 8 virtual-time Pull traces ([#26](https://github.com/anaregdesign/whistle/issues/26)) | Read completion from 14,998 to 15,001 ms with or without one conflict. Compare submission count and delivery. | [Pull budget tests](../sdks/go/direct/internal/broker/poll_budget_test.go) exercise caller cancellation, a slow Store and a lost reply after a timely submission. |
| 276 virtual-time [Push traces](../sdks/go/direct/internal/broker/push_differential_test.go) ([#30](https://github.com/anaregdesign/whistle/issues/30)) | Change the shared Subscription revision before each rejected Apply. Compare submission count and timing, caller result, history count, phase, reason, settled prefix and active count after restart. Check one dispatch and the original delivery identity, status and observation floor. | [Push tests](../sdks/go/direct/internal/broker/push_settlement_test.go) interleave operator writes, race expiry against reads and backoff, and distinguish a delayed commit from a lost reply. |
| 48 normal and redrive lane interleavings ([#27](https://github.com/anaregdesign/whistle/issues/27)) | Roll back after the redrive advances the shared reservation clock. Compare expiry, attempt count, settled prefix and active count with and without pause. | [Flow tests](../sdks/go/direct/internal/broker/flow_test.go) check a clipped retry at equality and a live retry before its retry due time on the lifecycle clock. |

For Push, `Settlement.pushTrace` starts after one HTTP observation. The
matrix covers 0, 1, 7, 8, 9 and 16 confirmed conflicts, timely and late
204, 503, no status and a lease clipped by message expiry. Further
inputs exercise cancellation, owner replacement and the lease deadline.
An uncertain Apply ends the loop even if the closing record is durable.
The comparison reopens the Store before the independent expiry timer runs.
It distinguishes a delivery failure that schedules another attempt from a
retry of the same KV settlement.

The Push settlement budget starts at reservation selection. The cutoff is
the earliest of the original monotonic deadline and the bounds implied by
service time at dispatch and response. `PushRead.limit` represents any
tighter cutoff accumulated between these samples. The clock and guard
values are inputs to the model. The rollback probes check ticks 29,999
and 30,000 after a 29,000 ms pre-dispatch delay, and ticks 22,000 and
22,001 after observing service time +9,999 at tick 2,000. The model
abstracts sub-millisecond timing, HTTP encoding and separate sender errors
accompanying a nonzero status. The Go tests use a simulated sender.

The comparison models a recovered committed reply as one successful
transition. Restart recreates the Broker against the same Store. The
tests exercise deterministic interleavings and virtual time. They cannot
establish exhaustive equivalence, disk crash safety, scheduler fairness
or a bound on the completion time of an in-flight Apply. Real Hitch voters
run in the separate image integration job.

## Review iterations for Issue #22

1. Applied the earlier five-failure example to a single-attempt policy,
   a future publication followed by immediate work, and expiry at the
   deadline. This exposed a fixed budget, head blocking and a missing
   terminal disposition. The original Dispatch and Whistle proofs now
   describe the default policy without TTL, extension or flow limits.
2. Checked scheduling, retry and flow independently. Resolved the order
   of pause, expiry, lease extension and command replay in the
   [decision record](delivery-plan.md). A retained command must pass
   authorization again. An uncertain commit can already consume capacity.
3. Checked agreement between the policy and settlement decisions, including
   equality at the final failure and the shared gate clock overtaking TTL.
   Rebuilt all modules, checked compiled proofs and inspected dependencies
   of every public theorem. These are separate projections. Identity
   mapping, index completeness and atomic updates of the projected rows
   remain obligations for the implementation and tests.
4. Matched the timer and sender paths against `stale_index` and
   `push_windows`. A deferred expiry must recheck its indexed deadline
   inside the transaction. A clock regression after dispatch must preserve
   the observed response time. Added `clock_order`,
   `rollback_cannot_restore` and `audit_clock` and repeated the full
   checks. Added regression tests for both races and for retention expiry
   observed through ExtendLease.

## Boundary cases

For [periodic publication](specification.md#periodic-publication),
`Publication.periodic_key_iff` relates key equality on one Topic to the
interval and slot number, assuming an injective ID encoding and a positive
interval. `Publication.periodic_duplicate` returns the original decision for
the same slot and digest while the bucket clock remains within the live
deduplication window. The proofs distinguish timer sampling from admission.
They assume the encoder and clock and do not prove that a timer fires.

The executable proofs in Whistle.lean cover HTTP 503 at seconds 0, 1, 3,
7 and 15. The fifth failure leaves ten history records, one reservation and
one closing record per attempt. The operator redrives at second 16. A new
Hitch event arrives at 17, a new attempt starts at 18 and the old reply at
19 has no effect. HTTP 204 at 20 resolves with fourteen records. Collection
one second before the 30-day boundary preserves the row. Collection at the
boundary removes it.

The duplicate external effect example permits a receiver to process an
attempt while its reply is lost. A second invocation can process the same
event after expiry and backoff. Only one success is recorded. Application
idempotency must cover both attempts. The proof shows two eligible calls,
without assuming knowledge of a remote system's internal state.

## Implementation checks

[CI](../.github/workflows/ci.yml) runs the Lean checks above for pull
requests and main. It checks the SHA-256 of the pinned Lean distribution
and rejects proof placeholders and custom axioms.
[Go checks](../scripts/check-modules.sh) cover the five modules in
[go.work](../go.work) and their standalone builds. The
[release workflow](../.github/workflows/release.yml) verifies a fresh
consumer for each [Go module tag](../README.md#go-releases). The common SDK
consumer check rejects dependencies on the Whistle Server, Hitch,
the old root module or examples. Only Server releases publish and verify an image.

| Check | Evidence |
| --- | --- |
| `go test -race ./sdks/go/direct/...` | [Broker tests](../sdks/go/direct/internal/broker) exercise concurrent reservations, ambiguous Apply outcomes, stale receipts, retry boundaries, competing operator actions, scope isolation and cleanup after history expiry. Time advances through an injected clock for the 7-day and 30-day boundaries. Virtual time also covers local bind notifications, remote progress, interrupted waits and retry scheduling. |
| Query tests | [GetEvent tests](../sdks/go/direct/internal/broker/query_test.go) interleave descriptor reads with expiry and binding. [History page tests](../sdks/go/direct/internal/broker/history_page_test.go) compare the chosen prefix with full Protobuf serialization at length and token boundaries. |
| Periodic publication | [Configuration](../sdks/go/direct/policy_test.go) and [broker](../sdks/go/direct/internal/broker/tick_test.go) tests cover opt-in, bounds, reserved IDs, grant scope, exact wire fields, a lost reply, shared replica state, restart, clock jumps, capacity failure and shutdown. [TestHitch](../server/integration/hitch_test.go) checks matching Pull and authenticated Push deliveries for two slots. |
| Schedule and flow | [Scheduling](../sdks/go/direct/internal/broker/schedule_test.go) covers promotion versus cancellation, restart, lost replies and logical expiry. [Flow](../sdks/go/direct/internal/broker/flow_test.go) covers shared rate and active counts, revoked scope, pause replay, audit eviction and admission races. |
| Timing | [Policy tests](../sdks/go/direct/internal/broker/delivery_policy_test.go) and [extension tests](../sdks/go/direct/internal/broker/extension_test.go) cover custom budgets, jitter bounds, clipped retries, Push response equality, rollback, active expiry, stale timers, retained DLQ and redrive. The three-voter test also exercises the new RPCs, a paused head expiring without Pull and a promoted Push. |
| Buf lint, format and regeneration diff | Generated Go messages and Connect handlers match the [wire schema](../pb/proto/whistle/v1/whistle.proto). |
| [Image integration](../scripts/check-hitch.sh) | A public SDK client talks to the actual Server with three Hitch voters, a loopback Push endpoint, a Server restart, autonomous lease expiry, multiple dead letters, redrive and discard. This runs separately from the unit tests. |
| [Metrics](metrics.md) | Go tests check scrape authorization, label bounds, admission pressure, saved outcomes, Pull timing and queue freshness. Image integration parses the authenticated scrape. Sampling and latency are outside the Lean model. |
| [API benchmarks](benchmarks.md) | CI exercises every broker scenario once and checks the SDK fan-out and four-partition backlog workloads with small counts. Timings have no pass threshold. Run repeated measurements separately. |
| [Subscriber tests](../examples) | A local SMTP sink and simulated Jobs API check dispatch and error handling without sending real mail or running a cloud Job. |

### Local coordination and guarded writes

[Publish tests](../sdks/go/direct/internal/broker/publish_test.go) cover cancellation
while waiting on a bucket, independent buckets, a competing replica and
overlapping Group bindings. A local wait for the first binding is capped at
200 ms. Even a woken Group reads its own cursor and checks the shared descriptor
before creating a new row. Normal binding uses an absence guard on the row.
Redrive still reads and validates the queued lifecycle.

[Settlement tests](../sdks/go/direct/internal/broker/lifecycle_test.go) exercise
concurrent identical replies at the lease boundary and a changed payload
revision. A fresh Pull decision requires the saved result to be absent.
Success deletes the exact body revision guarded at reservation. A replay
still verifies its caller and reads the saved decision.
[Push worker tests](../sdks/go/direct/internal/broker/worker_test.go) advance virtual
time through retries and lost replies. A confirmed settlement for the same
frame supplies the durable prefix for native ACK. A late HTTP response, an
uncertain Apply and a wake signal cannot supply that evidence. These tests
check implementation details outside the Lean model.

## Assumptions and limits

- Model steps represent serialized successful guarded transactions. A lost
  reply can leave the old or new state. Hitch supplies atomicity, an immutable
  log, durable obligations and fresh transport IDs. Restore and routing
  migrations are outside a fixed history.
- Digests and identifiers abstract collision-free equality. A receipt is a
  scoped capability. Its abstract owner includes the private invocation
  identity. Authentication, nonce generation, token protection, exact
  saved-result serialization and physical key layouts need implementation
  tests.
- Decision clocks retain nondecreasing floors even when the service clock
  rolls back. Arithmetic must not overflow. The original projections use
  seconds. The delivery policy, flow, settlement, scheduling and history
  models use milliseconds. The Pull budget uses monotonic elapsed time
  sampled immediately before submission.
- History models logical removal and contiguous immutable revision keys.
  Page authentication, byte fitting, payload decoding, Store scan behavior
  and physical reclamation need implementation checks.
- Operator authorization, eligibility for the chosen lane, ingress matching
  to a queued cycle and transaction recovery are preconditions. Recovery
  actions are projections of authorized commands. Dispatch validates attempt
  ownership, timing and mode. Their correspondence is proved per cycle.
- These results are safety statements. They do not establish network
  liveness, eventual success, sufficient capacity, a correct Go implementation
  or exactly-once external effects. The release gates in the contract remain
  separate from this design review.
