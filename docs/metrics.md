# Monitor Whistle with Prometheus

Set `WHISTLE_TLS_METRICS_CLIENT_URIS='["spiffe://example.org/monitor"]'`
and restart the Server. Issue a separate client certificate with this
[URI SAN](authentication.md) for Prometheus. Mount the client certificate
and its private key in Prometheus. The Server must trust its issuing CA.
Omitting the grant list or setting it to `[]` disables both the sampler
and the route (404). Missing identity returns 401 when HTTP is reached.
A client without a scrape grant receives 403. A metrics grant alone gives
no RPC access.

When embedding the [Direct SDK](../sdks/go/direct/README.md), the host
registers the optional scrape handler separately. Broker and storage metrics
cover both routes. RPC request counts, durations and in-flight handlers
cover ConnectRPC traffic.
Admission gauges and rejections cover both Direct and Remote calls.

Scrape each replica directly. Use the certificate name and CA of the API
listener. Restrict access to the monitoring network. The endpoint includes
standard `go_*` and `process_*` collectors and product-owned `whistle_*`
metrics. Prometheus adds `job` and `instance` to identify scrape targets.
The endpoint allows two concurrent scrapes per process, independently of RPC
admission. Scraping reads local
metrics and makes no Hitch calls.

```yaml
scrape_configs:
  - job_name: whistle
    scheme: https
    metrics_path: /metrics
    scrape_interval: 15s
    tls_config:
      ca_file: /etc/prometheus/ca/whistle.pem
      cert_file: /etc/prometheus/secrets/client.pem
      key_file: /etc/prometheus/secrets/client-key.pem
    static_configs:
      - targets: ["whistle-1.example.com:8443", "whistle-2.example.com:8443"]
```

The [example alerts](../deploy/prometheus/alerts.yml) cover scrape failure,
admission pressure, stale samples, aging work, native ACK lag and open dead
letters. Load the file through Prometheus `rule_files` and tune the windows to
the deployment. These examples keep the replica label for diagnosis. Check
sample freshness before interpreting an old value. For a busy partition,
consecutive samples with lag can refer to different offsets. Confirm whether
`HitchNext` is advancing with `GetProgress`.

## Upgrade to v0.7.0

Direct and Server v0.7.0 use the [shared Prometheus contract](prometheus.md).
Update recording rules, alerts and dashboards for the following changes.

| Previous family | New family | Query change |
| --- | --- | --- |
| `whistle_admission_rejections_total` | `whistle_rpc_admission_rejections_total` | Include `reason="overloaded"` or aggregate by `pool` for the previous grouping. |
| `whistle_admission_in_flight` | `whistle_rpc_admission_in_flight` | Keep the `pool` label. |
| `whistle_admission_capacity` | `whistle_rpc_admission_capacity` | Keep the `pool` label. |

New replicas emit only the new admission names. During a rolling update,
monitor old and new replicas separately until all targets have switched.
Revert the dashboard and alerts with the binary on rollback. Handler latency
now includes additional bucket boundaries at 0.00025, 30, 60 and 120 seconds.
Wait one full query window after rollout before combining replica histograms.
The new `whistle_rpc_in_flight` gauge counts executing Connect handlers.
Pool occupancy also includes Direct work, HTTP decoding and response writes.

## Request and storage metrics

| Metric | Labels | Meaning |
| --- | --- | --- |
| `whistle_rpc_requests_total` | `method, code` | Completed unary handlers, including authentication failures and saved replies. Code is `ok` or a Connect code. |
| `whistle_rpc_duration_seconds` | `method` | Handler histogram from decoded request to result, including polling. |
| `whistle_rpc_in_flight` | `method` | Active unary handlers including Pull wait, from handler entry to return. |
| `whistle_rpc_admission_in_flight`, `whistle_rpc_admission_capacity` | `pool` | Current occupancy and limit across decoding, handling and response writing. |
| `whistle_rpc_admission_rejections_total` | `pool, reason` | A full pool (`reason="overloaded"`) rejects Remote requests with HTTP 503 before decoding and Direct calls as unavailable. Pools are `calls`, `pull`, `settlements` and `operations`. |
| `whistle_storage_operations_total` | `source, operation, result` | Broker calls returning `ok`, `conflict`, `unknown`, `full`, `deadline_exceeded`, `canceled` or `error`. |
| `whistle_storage_operation_duration_seconds` | `source, operation` | Histogram of elapsed time for `get`, `scan`, `apply`, `inspect`, `receive` or `ack`. |
| `whistle_storage_mutations_total` | `source` | Keys put or deleted in confirmed successful Apply calls. |

Method names come from generated procedures. A source is a Direct or Remote method or
`background` for bootstrap, sampling, periodic publications, maintenance and transport workers.
A storage operation measures one call at the [Store boundary](../sdks/go/direct/internal/storage/storage.go).
An Apply may include reconciliation. Receive includes idle time. These totals
cannot establish disk I/O or count internal Hitch requests. Failed decoding,
route misses and full pools do not enter the unary handler. Monitor HTTP
errors at ingress as well. Serialization or transport can fail after an
`ok` result.

See [broker metrics](broker-metrics.md) for publication, delivery, Pull
waits, Push, worker failures, maintenance, queue state and DLQ observations.
Use the [benchmarks](benchmarks.md) to reproduce a performance symptom.
Counters reset with the process. Restrict the following queries to one
deployment when monitoring multiple clusters.

## Investigate a change

Compare occupied slots with capacity for each pool and replica. Check the
rate of rejected calls to distinguish brief peaks from sustained overload.

```promql
whistle_rpc_admission_in_flight{job="whistle"}
/ whistle_rpc_admission_capacity{job="whistle"}
```

```promql
sum by (instance, pool, reason) (rate(whistle_rpc_admission_rejections_total{job="whistle"}[5m]))
```

Compare p95 handler latency in seconds and error rates by method. Separate
Pull from other RPCs because idle calls can wait 15 seconds.

```promql
histogram_quantile(0.95, sum by (le, method) (rate(whistle_rpc_duration_seconds_bucket[5m])))
```

```promql
sum by (method, code) (rate(whistle_rpc_requests_total{code!="ok"}[5m]))
```

Check mean storage calls per GetEvent, then identify which operations account
for time. An increase in calls with stable individual latency suggests more
work per lookup. Inspect fan-out and pre-relay traffic. Use the first ratio
only on targets serving exclusively Connect requests. Embedded Direct calls
also contribute to the storage numerator.

```promql
sum by (operation) (rate(whistle_storage_operations_total{source="GetEvent"}[5m]))
/ scalar(sum(rate(whistle_rpc_requests_total{method="GetEvent"}[5m])))
```

```promql
sum by (source, operation) (rate(whistle_storage_operation_duration_seconds_sum{source!="background"}[5m]))
/ sum by (source, operation) (rate(whistle_storage_operation_duration_seconds_count{source!="background"}[5m]))
```

Inspect uncertain, capacity-limited and conflicting Apply results. Conflicts
can be retried inside one RPC. For unknown outcomes, reconcile the original
operation using the [API contract](specification.md) before taking action.

```promql
sum by (source, result) (rate(whistle_storage_operations_total{operation="apply",result!="ok"}[5m]))
```
