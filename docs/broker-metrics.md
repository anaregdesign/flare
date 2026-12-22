# Broker metrics

Enable [Prometheus scraping](metrics.md) on each Whistle replica.
Counters and histograms describe that process since startup. Aggregate
rates across replicas of the same cluster. Queue and dead-letter gauges
show shared state, so summing them across replicas double-counts work.
Scope the examples below to one deployment.

## Publish and delivery

| Metric | Labels and meaning |
| --- | --- |
| `whistle_publications_total` | Confirmed decisions per `topic`. The `result` is `accepted` for a new publication, `duplicate` for a successful retry, or `conflict` for ID reuse with changed content. |
| `whistle_tick_publish_failures_total` | [Periodic and acquisition Tick Publish](configuration.md#periodic-ticks) calls without a confirmed success per `topic`, excluding shutdown. Other replicas may have succeeded. Confirmed decisions also use `whistle_publications_total`. Each replica can observe a duplicate for the same slot. |
| `whistle_pull_responses_total` | Successful broker responses by `result` (`delivered` or `empty`). |
| `whistle_pull_waits_total`, `whistle_pull_wait_seconds_total` | Count and elapsed time of completed polling pauses after an unsuccessful reservation. A confirmed local bind wakes one waiter. Absent and active heads are rechecked after 200 ms. A waiting head uses the remaining retry delay, capped at 2 seconds per check. A long poll may pause many times. Includes partial pauses on cancellation or timeout. Excludes storage calls and transaction backoff. |
| `whistle_delivery_reservations_total` | Reservations confirmed for dispatch per `subscription` and `lane` (`normal` or `redrive`). A handler may still fail to run. |
| `whistle_delivery_settlements_total` | Confirmed attempt closures and bound heads retired at TTL per `subscription` and `lane`. The `outcome` is `STATE_ACKNOWLEDGED`, `STATE_RETRY_WAITING`, `STATE_TTL_EXPIRED` or `STATE_DEAD_LETTERED`. The [Protobuf reason](../pb/proto/whistle/v1/whistle.proto) distinguishes Nack causes, HTTP rejection, transport failure and lease expiry. Success has `reason="REASON_UNSPECIFIED"`. |
| `whistle_push_duration_seconds` | Histogram per `subscription` and `result` (`2xx`, `3xx`, `4xx`, `5xx`, `transport_error` or `other`). Times the sender, including credential acquisition. A response can arrive too late to settle. |
| `whistle_operator_actions_total` | Confirmed actions per `subscription` and `action` (`STATE_REDRIVE_QUEUED` or `STATE_DISCARDED`). |

Saved replies over Connect count as RPCs and can read storage. They add no settlement or operator action. Ambiguous writes and
process exits can leave decisions unobserved. Use delivery history for
auditing individual decisions.

To diagnose slow Pull calls, estimate the fraction of handler time spent
waiting between reservation attempts over a window longer than a poll.
Use this ratio only for targets serving Pull exclusively over Connect.
Direct calls share the broker wait counter and bypass the handler histogram.

```promql
sum(rate(whistle_pull_wait_seconds_total[5m]))
  / sum(rate(whistle_rpc_duration_seconds_sum{method="Pull"}[5m]))
```

Waits accrue during a call, while handler durations accrue at completion.
The ratio can temporarily exceed one. Compare empty responses, queue
backlog and storage latency before treating wait time as a bottleneck.

Find the subscriptions scheduling retries or exhausting their attempt budget.

```promql
sum by (subscription, lane, outcome, reason) (
  rate(whistle_delivery_settlements_total{outcome!="STATE_ACKNOWLEDGED"}[10m])
)
```

## Queue health and maintenance

Scrapes serve in-memory samples. RPC-only replicas have no queue sampler.
With metrics enabled, one Camp control task per Namespace rotates
through configured scopes (Subscription, lane, partition) using the same
consistent reads as `GetProgress`. It starts one scope every 15 seconds
divided by the scope count, with a minimum interval of 500 ms and a 2-second
timeout per scope. A healthy round takes about 15 seconds for up to 30
scopes and at least 128 seconds at 256 scopes or 4,096 seconds at 8,192
scopes in one Namespace. Slow storage extends a round. Inspect sample age
before interpreting a gap. This telemetry never drives allocation or delivery.
Once per Subscription per round, one additional Scan requests the oldest
open dead letter. The timestamp gives presence and age without enumerating
the DLQ. These reads appear under `source="background"` in storage metrics.

| Metric | Meaning |
| --- | --- |
| `whistle_queue_backlog` | Appended events awaiting settlement per `subscription`, `lane` and `partition`. Excludes pre-relay work and open dead letters. |
| `whistle_queue_cleanup_lag` | Settled events awaiting native Hitch ACK per scope (0 or 1). Persistent lag warrants checking worker retries and Hitch ACK errors. |
| `whistle_queue_oldest_age_seconds` | Physical oldest pending age at inspection per scope. Can include cleanup lag. |
| `whistle_queue_sample_timestamp_seconds` | Time of the most recent successful progress read per scope. |
| `whistle_dead_letter_oldest_timestamp_seconds` | Oldest unresolved failure time per `subscription`, or zero for an empty DLQ. |
| `whistle_dead_letter_sample_timestamp_seconds` | Time of the most recent successful DLQ inspection per `subscription`. |
| `whistle_worker_retries_total` | Per-scope bind, delivery and ACK failures entering backoff. A shared receiver reconnect has no single scope and appears in worker logs. |
| `whistle_maintenance_failures_total` | Failed scans and delayed items by `index` (`lease`, `ttl`, `retry`, `schedule`, `schedule-gc`, `dedup-gc`, `history-gc` or `purge`). |
| `whistle_maintenance_oldest_due_timestamp_seconds` | Earliest deadline seen at the start of the last successful scan of each timed index, or zero if empty. Excludes untimed `purge` work. Check for sustained overdue deadlines across sweeps. |

Timestamps are Unix seconds. Sample timestamps start at zero. Failed
observations retain previous values. Allow a full round after startup,
then check for stale samples. For example, flag a queue sample older than
three minutes.

```promql
time() - whistle_queue_sample_timestamp_seconds > 180
```

Show the oldest open dead-letter age in seconds using fresh samples only.

```promql
max by (subscription) (
  (time() - (whistle_dead_letter_oldest_timestamp_seconds > 0))
  and (time() - whistle_dead_letter_sample_timestamp_seconds < 180)
)
```
