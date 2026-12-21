# Prometheus and health probes

[Flashlight #137](https://github.com/anaregdesign/flashlight/issues/137),
[Searchlight #12](https://github.com/anaregdesign/searchlight/issues/12) and
[Whistle #39](https://github.com/anaregdesign/whistle/issues/39) share this contract.
Use the [configuration reference](configuration.md) to configure each listener.

## Responsibility boundary

The application owns business authorization. It decides which operations a
user may request, on which data, and supplies a trusted caller identity to the
[Go SDK](../sdks/go/contract.md). An application must check access before
using its service credentials for a user. Each product continues to enforce
its existing identity checks, resource grants, data isolation and operator
boundaries. Keep management credentials separate. There is no shared role
database or policy language. Server and metrics access retain the existing
product authentication requirements.

## Glossary and metric names

**MET-01** Every product family starts with `flashlight_`, `searchlight_` or
`whistle_`. Standard `go_` and `process_` families retain their standard names.
Set a distinct scrape job per product and preserve instance identity. Use
bounded, configured label values. Do not include request data or credentials.

| ID | Term | Definition | Used by |
| --- | --- | --- | --- |
| MT01 | Family | One metric name, type and set of label keys. Histogram buckets, count and sum belong to that family. | MET-01, MET-02 |
| MT02 | Handler | A generated Connect RPC invocation. A stream lasts until the handler returns. | MET-02 |
| MT03 | Admission | Allocation of capacity before entering the handler or local operation. | MET-03 |
| MT04 | Pool | Bounded group of slots shared by a configured class of requests. | MET-03 |
| MT05 | `method` | Generated method name with original case, without a service path. | MET-02 |
| MT06 | `code` | `ok` or a Connect status name. Explicit codes take priority over wrapped context errors. Unrecognized errors use `unknown`. | MET-02 |
| MT07 | `reason` | Cause of rejection. A full pool uses `overloaded`. Other causes describe product constraints. | MET-03 |
| MT08 | Scrape | Prometheus reads one target's text response at `GET /metrics`. It attaches `job` and `instance`. | MET-04 |
| MT09 | Drain | A serving process stops accepting new work before shutdown. | OPS-01 |

**MET-02** Handler measurements exclude pre-handler rejections. The duration
histogram uses seconds. A request accepted by a local Go client can occupy
a shared pool without generating a Connect handler observation.

**MET-03** Pool occupancy measures actual slot use. Its lifetime can include
decoding and response writes. Compare occupancy with capacity for the same
target and pool. Domain operations such as storage commits, index publication
and message delivery keep their distinct meanings.

| Suffix | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `rpc_requests_total` | Counter | method, code | Completed handlers |
| `rpc_duration_seconds` | Histogram | method | Elapsed handler time |
| `rpc_in_flight` | Gauge | method | Active handlers |
| `rpc_admission_rejections_total` | Counter | pool, reason | Refused admissions |
| `rpc_admission_in_flight` | Gauge | pool | Occupied slots |
| `rpc_admission_capacity` | Gauge | pool | Maximum slots |

The common finite bucket limits in seconds are
`0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 25, 30, 60, 120`.
The final bucket is `+Inf`. Series can appear only after the first event.

For the [shared receiver](receiver.md), the `receive` storage operation
counts each member frame or member error. Attribute the wait for that frame
to its Namespace. A wait can span a long idle period. It does not measure
the time between Publish and delivery. A failure of the entire set has no
single member and appears in the worker log.

**MET-04** Use separate jobs and filter out old histograms without a method
during upgrades. This PromQL example reports handler p95 in seconds per
product job and method. Wait for a full fresh window after a bucket change.

```promql
histogram_quantile(0.95,
  sum by (job, method, le) (
    rate({__name__=~"(flashlight|searchlight|whistle)_rpc_duration_seconds_bucket",method!=""}[5m])
  )
)
```

For migration details see [Flashlight](https://github.com/anaregdesign/flashlight/blob/main/docs/operations.md),
[Searchlight](https://github.com/anaregdesign/searchlight/blob/main/docs/metrics.md)
and [Whistle](https://github.com/anaregdesign/whistle/blob/main/docs/metrics.md).

## Health probes

**OPS-01** After transport and access checks the foreground Server returns an
empty body and `Cache-Control: no-store` for both GET and HEAD. A listener
that can respond returns 204 at `/livez` without consulting storage, including
during drain. At `/readyz` it returns 204 when ready to serve and 503 during
drain or when product readiness checks fail. A storage outage should remove
a target from traffic without inducing a restart loop.

## Verification

**OPS-02** Run the same commands from each repository root.

```sh
(cd formal && lake build && lake env lean -DwarningAsError=true Verify.lean)
scripts/check-environment.sh
scripts/check-operations.sh
```

The [Lean model](../formal/ServiceOperations.lean) and
[signature audit](../scripts/verify-operations.lean) cover all three products.
`distinct` and `complete` check the inventory and uniqueness of 18 names.
`counters`, `histogram`, `handler_labels` and `admission_labels` classify
the six families. `live` and `ready` give status codes for each pair of
drain and health inputs. CI compares the generated inventory to the checked-in
rows. `TestMetricContract` parses an actual scrape and checks names, types,
labels and buckets. `TestProbeContract` checks both HTTP methods. These tests
cover the Go implementation. The model assumes correct health inputs and
does not prove authentication, timing accuracy, network behavior or availability.
