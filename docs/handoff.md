# Assignment handoff

[Whistle #50](https://github.com/anaregdesign/whistle/issues/50) builds on
[worker ownership](hosting.md#worker-ownership) and
[Hitch #195](https://github.com/anaregdesign/hitch/issues/195).
Closing a stream alone can leave a replacement waiting the rest of a
30-second lease. A clean shutdown can now release it early.

## Glossary

Use the [common vocabulary](specification.md#common-glossary),
[Namespace](namespace.md) and [hosting](hosting.md) definitions.

| ID | Term | Meaning | Use |
| --- | --- | --- | --- |
| HO01 | Assignment | Hitch's temporary exclusive right to receive for one protected Group on one Topic partition in a Keyspace. The native Consumer is unique to this live worker run. | WH-HO-01, WH-HO-02, WH-HO-03, WH-HO-04 |
| HO02 | epoch | Positive unsigned 64-bit Hitch Assignment number within this scope and pinned cluster incarnation. Reopening a stream under the same live Assignment retains it. | WH-HO-02, WH-HO-03, WH-HO-04 |
| HO03 | quiescence | Camp admission has stopped and every admitted Step has returned. A cancellation request alone does not establish quiescence. | WH-HO-01 |
| HO04 | release | A conditional Hitch operation that clears the current Assignment and outstanding transport token, preserving Group progress. | WH-HO-01, WH-HO-02, WH-HO-03 |
| HO05 | acquisition Tick | An optional ordinary publication prompting a receiver to check its durable work when a new source Assignment is observed. | WH-HO-04 |

## Requirements

**WH-HO-01** On normal shutdown stop dispatch and drain admitted work.
A shared host calls Camp `Quiesce`, drains RPCs, joins the pool, then calls
`ReleaseAssignments(ctx)` before `Close` within its shutdown budget.
Reject Assignment release before quiescence. Use one pass per worker run and bounded
concurrency across all Namespaces. The host may escalate to Camp `Drain`
on timeout and skip release. Closing a borrowed registration alone must
never terminate the shared pool. An RPC-only host has nothing to release.
A dedicated `RunWorkers` handles cancellation itself. Allow nine seconds
for cleanup, up to seven seconds to join and the remaining budget for
release. On timeout cancel remaining work,
join and leave recovery to expiry. Cleanup depends on cooperative I/O.

**WH-HO-02** Use batch controls to inspect the Assignment of each protected Group used by this worker run, including
idle and redrive lanes. Attempt release only for a live Assignment
(`LeaseActive`), the same Consumer, generation, roster owner when managed
and a positive observed epoch. Hitch must check the same principal, scope,
Consumer, epoch, observed generation, routing revision and pinned incarnation at commit.
A competing acquisition after inspection fences a stale release. A lost reply
may hide a successful commit. Confirm ownership again before repeating the
same release. Retry only an `Unavailable` result, at most twice per inspection
or release with delays of 50 then 100 ms within the original shutdown budget.
Keep the same Consumer and epoch. A changed owner or epoch completes cleanup
for this worker. A successful inspection with the same Group, routing
revision and pinned incarnation also confirms an expired lease when
`LeaseActive` is false, even if the expired owner is still present. This does not confirm a release commit. Never retry a
fenced request or repeat a release after a failed inspection. Report unconfirmed cleanup for recovery at expiry.
No release advances the native offset, issues an
ACK, changes a Whistle lease or alters the durable settled prefix or history.

**WH-HO-03** On each [receiver](receiver.md) open, set
`ExpectedAssignmentEpoch` from Inspect, including zero for a fresh Group,
and enable `WaitForAssignment`. A release increments the epoch, fencing
a delayed opening request. A rejected opening requires fresh inspection.
Hitch rejects release at the top two unsigned 64-bit values to avoid
overflow during release or the next acquisition.
A competing live Assignment waits inside Hitch for a committed change or
expiry. Recheck authority on wake. Keep transport error
backoff for failures. A crash, missed signal or skipped release still
allows acquisition at the native deadline under fair scheduling and a
healthy Store. A replacement must follow the [existing settlement
rules](specification.md#5-durable-history-and-physical-ack) for the same
head. A live application attempt stays protected through handoff.

**WH-HO-04** The optional Topic boolean `tick_on_assignment` defaults to
false. Enabling it requires `tick_interval` and exactly one Push Group on
one partition. Only a successful source receiver observation, including
an empty readiness frame, may request an acquisition Tick. Ignore zero,
repeated and older epochs and redrive observations. Coalesce hints to the
largest pending epoch. Use the same serial Camp task, publisher grant,
five-second call budget, reserved ID prefix and ordinary guarded Publish
as [periodic publication](specification.md#periodic-publication).
Keep UTC slots independent. Both triggers are best effort. After a failed
or ambiguous publication keep the periodic schedule. Receivers must
tolerate missing, late and duplicate signals and recheck application state.

For Assignment epoch 7 set `id` to `whistle.tick.v1/assignment/7` and `data` to
the literal UTF-8 bytes of `{"assignment_epoch":7}`. Substitute the
canonical unsigned decimal epoch in both places. Use the periodic
`source`, `type` and `content_type` and leave other producer metadata unset.

## Accepted and rejected examples

- WH-HO-01 and WH-HO-02. A pending Push delays release. After it finishes,
  inspect the idle Group and release epoch 7. Reject the old token after
  epoch 9 acquires the same head. Never release epoch 9 on behalf of 7.
- WH-HO-03. A waiting replica can take over before the old deadline after
  release commits. Without a commit or expiry, a wake cannot grant ownership.
  A settled head needs only cleanup. An active Pull receipt remains valid.
- WH-HO-04. Observations 7, 7, 6, 8 can yield 7 then 8, or just 8 if
  coalesced. Reject the option on a Pull Topic or without a periodic fallback.
  A caller cannot submit the reserved ID even with a publisher grant.
