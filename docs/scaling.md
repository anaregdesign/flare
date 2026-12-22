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

**WH-CAP-01** A client can see both the current and original zero-based
partition number. Each must fit below some positive uint32 partition count,
so the inclusive range is 0 to 4,294,967,294. Validate both on Pull and Push,
preserving the normal lane equality rule. This check is independent of the
current Server registration limits. The remaining Server and Direct scope
changes are tracked by the linked issues.
