# Scoped configuration and assigned delivery

[Issue 53](https://github.com/anaregdesign/whistle/issues/53) governs local
admission and safe restart. [Issue 54](https://github.com/anaregdesign/whistle/issues/54)
governs registration and live changes. Both Server modes use Direct.

## Glossary

| ID | Term | Meaning |
| --- | --- | --- |
| WC01 | Registration budget | Three positive limits for total Namespaces, delivery scopes (WN04) and charged metadata on one runtime. Independent of Camp and Hitch capacity. |
| WC02 | Binding | One authorized Hitch Topic definition with its own revision, digest and cluster incarnation. Includes protected source or redrive Groups. |
| WC03 | Cutover | A guarded manifest change during a quiescent restart. Preserves the existing history, signing key and settled cursors. |
| WC04 | Allocation | The latest complete Hitch assignment snapshot for one Consumer. Indexes refer to the immutable local registration list. |
| WC05 | Confirmed owner | The same Consumer, generation, cluster incarnation, routing revision and nonzero epoch observed after joining all Steps. |

## Requirements

**WH-CAP-01** Register both lanes of every Subscription at equal positive
partition count. Charge the complete configuration before opening a client.
Defaults are 1,024 Namespaces, 65,536 scopes and 268,435,456 metadata bytes.
Charge policy input bytes, Namespace names and routing JSON, 64 KiB per
Namespace and 2,048 bytes per scope. These are accounting units, separate
from payload credit and RSS. Bound file reads, decode one definition at a time,
and use paged TopicMetadata for live definitions. An inline Namespace array
or its mounted file describes the entire selection. Hitch controls native
partition, Group, Topic and retention limits. A client can see both the
current and original zero-based partition number. Each must fit below some
positive uint32 partition count, so the inclusive range is 0 to 4,294,967,294.
Validate both on Pull and Push, preserving the normal lane equality rule.

**WH-CAP-02** Reject quota excess, arithmetic overflow, duplicate or invalid
identities, partial declarations, mismatched source and private lanes,
nonexclusive coordinator grants, CDC and any retention other than protected
until ACK with at least 328,192 bytes. Inspect each relevant live definition
and Group against its own pins. An unrelated update never changes those pins.
A valid declaration may still exceed host registration or transport budgets.

**WH-CAP-03** Stop and join all hosts for a Namespace before changing its
routing domain. Finish all pending delivery, retry, schedule and DLQ work.
Only monotone partition expansion of an unchanged lane layout and delivery
policy is supported. Update all affected source and private definitions,
mount the complete matching declaration and restart. Require the same cluster
and history, matching revisions on both sides of a pair, settled cursors at
the native end and no live obligations. Reject mixed generations of the
routing plan or a revision rollback. Commit the manifest under a revision
guard. Every write checks the observed manifest revision. Native
publication also checks the Topic routing revision. A failed restart never deletes history or silently creates a
replacement. Operator exclusion during cutover is an assumption.

**WH-RUN-01** A worker run borrows one Camp Receiver with 8 MiB, at most
eight outstanding frames and events and 4 MiB of Hitch payload credit.
RPC-only uses zero. Watch all declared positions with one stable Consumer
identity per process. Choose unique roster names externally. Omission selects
a fresh identity for unmanaged Groups. Rebalance stays with the operator.
Inspect and subscribe only assigned positions at runtime. Apply a fresh
snapshot after a gap. Close and join the old set before replacing the
selection, retain durable attempts and suppress removed work. The selection
is partitioned into eight consecutive rows of width ⌈size/8⌉ and read column
by column, skipping empty cells. This permutation spreads adjacent grants
across the selection without topology knowledge. Local credit, assignment
identity and per-lane order do not change. An empty
selection waits on WatchAssignments without opening an empty set.

**WH-RUN-02** Use batch inspections for startup and handoff, including
attempted lanes with no readiness frame. After Quiesce and join, release
only confirmed local owners. For more than 1,024 pins apply the same
eight-row permutation as the Receiver. Submit consecutive slices of at
most 1,024 under the same absolute deadline, one SDK call at a time.
Retain the original position index when collecting each result. Hitch
may split each call further by destination and encoded size. After ambiguity, reinspect and retry only
unchanged original pins under WH-HO limits. Never ACK uncommitted work.
Treat fenced ownership separately from confirmation of a release.
Unconfirmed handoff reports failure under the original deadline and relies
on lease expiry. Keep acquisition Ticks and parked delivery semantics.

**WH-RUN-03** An extra destination consumes transport budget. A legal
member only needs one fitting window. Retry transient exhaustion with
bounded backoff. Never infer assignment changes by polling Inspect.
Flow control is still a guarded per-Subscription transaction across
replicas. One live attempt per lane and partition remains authoritative.
Camp charges metadata registrations separately from active work.

## Evidence and limits

The [Lean model](../formal/Scale.lean) covers exact quotas, preserved
history across authorized growth, membership selection and pinned cleanup.
[CI](../scripts/check-hosting.sh) compares executable decisions with Go,
including invalid and exact quotas, unsafe switches, empty membership and
changed pins. The [verification record](verification.md) separates model
results and implementation tests. Proofs assume authentic Hitch replies,
exclusive cutover, unique active roster identities and eventual scheduling.
They exclude physical memory, latency, network progress and operator actions.
