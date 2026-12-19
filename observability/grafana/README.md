# AIBrix Grafana Dashboards

Import these JSON files into Grafana after Prometheus is scraping AIBrix
metrics (typically via `kube-prometheus-stack` and the ServiceMonitors under
[`../monitor/`](../monitor/)).

## Dashboards

| File | Purpose |
|------|---------|
| `AIBrix_Control_Plane_Runtime_Dashboard.json` | Controller-runtime reconcile / workqueue / process resources |
| `AIBrix_Envoy_Gateway_Dashboard.json` | Envoy Gateway proxy traffic |
| `AIBrix_vLLM_Engine_Dashboard.json` | vLLM engine latency and throughput |
| `AIBrix_ModelClaim_Runtime_Dashboard.json` | ModelClaim lifecycle + warm-pool KV / HBM density |
| `AIBrix_Phase0_Performance_Baseline_Dashboard.json` | Strategy-independent Phase 0 performance telemetry (traffic vs. capacity, gateway vs. engine queue wait, TTFT/TPOT by source, concurrency curves, cache efficiency, data quality) |

Official import URLs are also listed in
[Observability](../../docs/source/production/observability.rst).

For requests with an identified model, gRPC Canceled preserves an already-recorded
response outcome. Otherwise, completed requests record `gateway_request_success`/200
and incomplete requests record `client_cancelled`/499. Outside shutdown,
incomplete EOF without a recorded outcome records `client_cancelled_eof`/499.
These are metric classifications; the Canceled branch still returns gRPC Canceled.
A completed ImmediateResponse failure (for example, malformed non-streaming
upstream JSON) also prevents a later success increment at proactive completion
or in the completed-EOF fallback. A recorded response outcome also suppresses
later incomplete-EOF, gRPC receive-error, and pre-receive context-cancel counters.
Send-failure and shutdown accounting are unchanged.

## Import

1. Open Grafana → **Dashboards** → **New** → **Import**.
2. Upload a JSON file from this directory (or paste the raw GitHub URL).
3. Select your Prometheus datasource when prompted (`DS_PROMETHEUS`).

## Query Gateway Pod Outstanding Requests

Scrape each gateway plugin replica's `/metrics` endpoint once to collect
`gateway_pod_outstanding_requests`, using the shipped
[`service_monitor_gateway_plugin.yaml`](../monitor/service_monitor_gateway_plugin.yaml).
This recipe assumes the Kustomize installation in `aibrix-system`: the monitor
selects Services labeled `app: gateway-plugins`. For a Helm installation, add
`app: gateway-plugins` to the gateway plugin Service's `metadata.labels` to use
this monitor, and set `spec.namespaceSelector.matchNames` to the release's
namespace. The chart's default Service labels do not match this selector.
The Envoy `/stats/prometheus` endpoint
configured in [`service_monitor_gateway.yaml`](../monitor/service_monitor_gateway.yaml)
does not expose this metric.

This Gauge counts requests tracked locally by a gateway that were routed to a
target inference pod and have not been finalized. It excludes requests sent
directly to the engine or still waiting for pod selection. It is not the engine's
GPU-running request count or the estimate from `realtime_num_requests_running`.

On `/metrics`, labels `namespace` and `pod` identify the target inference
pod; `gateway_pod` identifies the reporting gateway. `model` comes from the pod's
`model.aibrix.ai/name` label, falling back to the same annotation or an empty
value. The count is a pod total across all models and adapters, not a per-model
request count. This uses the same inference pod identity labels as the shared
gateway metric exporter.

For prefill/decode (PD) disaggregated models, the ledger tracks the selected
decode pod, not the prefill pod. Prefill-only pods therefore emit zero even
while serving prefill requests; this metric cannot diagnose load imbalance
between prefill pods. `gateway_prefill_outstanding_requests` tracks prefill
requests separately per gateway, without a target pod label.
`pd_token_load_decode_tokens` provides estimated prompt-token load for decode
pods, but uses `pod_name` for their names; joining it with this metric requires
label normalization.

Cardinality is one series per gateway per cached inference pod, including idle
pods: G gateways caching the same N pods emit G × N series. Each scrape visits
all cached pods, so collection work and response size grow with N.

When a pod is removed from the cache, its series disappears even if unfinished
requests remain in the recently deleted pod snapshot during the grace period.
Pod deletion can therefore cause a dip in the aggregate without requests having
drained; a disappearing series is not evidence of request completion.

The shipped ServiceMonitor uses Prometheus' default `honor_labels: false`.
The operator adds the gateway's `namespace` and `pod` target labels. At ingestion,
the inference pod's labels become `exported_namespace` and `exported_pod`;
`namespace` and `pod` identify the gateway scrape target. `gateway_pod` still
identifies the reporting gateway. The existing
[gateway plugin dashboard](AIBrix_Envoy_Gateway_Plugins_Dashboard.json) uses
`exported_pod` for the same inference pod dimension. The `model` label follows
the existing gateway metric convention.
[Prometheus scrape configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#scrape_config)

```promql
# Total outstanding requests per inference pod across gateway replicas
sum by (exported_namespace, exported_pod) (gateway_pod_outstanding_requests)

# Identify which gateway retains a count after traffic has drained
sum by (gateway_pod, exported_namespace, exported_pod) (gateway_pod_outstanding_requests)

# Aggregate by model only for single-model pods
sum by (exported_namespace, model) (gateway_pod_outstanding_requests)
```

These are gateway-local counts, so sum them across gateway replicas rather
than using `max` to deduplicate repeated engine observations. Scrape each
replica once to avoid double-counting.

With effective `honorLabels: true` on the `metrics` endpoint, replace
`exported_namespace` and `exported_pod` with `namespace` and `pod` in these
queries. This setting affects all metrics on the endpoint.
`spec.overrideHonorLabels: true` on the Prometheus resource forces the default
behavior. Conflicts are resolved independently for each label: custom scrape
configurations that do not supply a conflicting target label keep the original
inference label name. Use the labels produced by your scrape configuration;
this change does not modify the ServiceMonitor settings.
[Prometheus Operator API reference](https://prometheus-operator.dev/docs/api-reference/api/#monitoring.coreos.com/v1.CommonPrometheusFields)

For multiple clusters, also retain your cluster label.

A persistent nonzero value reflects the gateway's local accounting state; it
does not prove that the engine is still executing requests.

## Query Gateway Per-Pod Output Rate

The same endpoint exports, per target pod and with the same labels, what each
gateway measured from the requests it routed:

| Metric | Meaning |
|---|---|
| `gateway_pod_output_tokens_per_request_second` | Output tokens per second of one request's time on the pod, smoothed over ~1-minute windows. |
| `gateway_pod_output_rate_age_seconds` | Seconds since that value was last updated. |
| `gateway_pod_requests_without_output_tokens_fraction` | Share of the pod's requests that finished without output tokens in the last window in which any finished. |
| `gateway_pod_requests_without_output_tokens_fraction_age_seconds` | Seconds since that value was last updated. |

`load-balance` reads the rate as a pod's capacity and ignores a value older than
3 minutes. Read both values with their age:

- **They keep their last value.** The rate is only updated by a window in which
  `AIBRIX_OUTPUT_RATE_MIN_SAMPLES` (default 8) requests with output tokens
  completed, and the fraction only by a window in which a request finished. An
  idle or low-traffic pod reports an old value until it is deleted.
- **The fraction is not a failure rate.** A streaming request sent without
  `stream_options.include_usage` reports no output tokens, so it counts here and
  not in the rate.
- **The rate covers the whole request**, including queueing and prompt
  processing, so pods serving different request mixes read differently on the
  same hardware.
- **One value per pod.** On a pod that serves several models it covers all of them.

```promql
# Per-request output rate per pod, only where it was updated in the last 2 minutes
gateway_pod_output_tokens_per_request_second
  and on (gateway_pod, target_namespace, target_pod) gateway_pod_output_rate_age_seconds < 120
```

Gateway cache initialization through `InitWithOptions` is guarded by
`sync.Once` and supports one store per process. The collector retains that
store until it is unregistered after `stopCh` closes. Registration failures are
logged and initialization continues; a duplicate registration leaves the
existing collector attached to its original store. In-process store replacement
is unsupported; tests that initialize collectors directly must use an isolated
registry or wait for the previous collector to unregister before registering
another store in the same registry.

The collector registers with `prometheus.DefaultRegisterer`. Wrapping the
registerer with a `namespace` or `pod` const label is unsupported: it duplicates
the collector's variable labels, so registration fails and the metric is not
exposed.
This registration-time conflict is separate from Prometheus' scrape-time label
handling described above.

## Query Cross-Gateway Running-Request Estimates

`realtime_num_requests_running` estimates in-flight requests for an inference
pod by adding the reporting gateway's local count to recent counts available
from other gateways. The value is a pod total across all models and adapters.
`model` comes from the pod's `model.aibrix.ai/name` label, falling back to the
same annotation or an empty value.

Unlike the local counts in `gateway_pod_outstanding_requests`, these estimates
overlap across reporting gateways and can differ with snapshot freshness.
Do not sum them across gateway replicas: doing so can double-count requests.
Select a reporting gateway with `gateway_pod` when inspecting an estimate.
Use this gauge to inspect the cross-gateway load estimate available to a
particular gateway, including its remote-freshness fallbacks. To count locally
tracked unfinished requests across gateways, sum
`gateway_pod_outstanding_requests` instead.

This gauge follows the shared gateway metric label schema: on the raw plugin
`/metrics` endpoint, `namespace` and `pod` identify the inference pod, and
`gateway_pod` identifies the reporting gateway. It retains this schema rather
than adopting the separate labels of `gateway_pod_outstanding_requests`;
aligning those schemas requires a separate compatibility decision.

With the shipped ServiceMonitor and effective `honor_labels: false`, the
gateway's `namespace` and `pod` scrape target labels collide with the inference
pod labels. Prometheus stores the inference pod identity as
`exported_namespace` and `exported_pod`. Each collision is resolved independently.
With effective `honor_labels: true`, the sample's `namespace` and `pod` labels
remain the inference pod identity. For example, when both collisions occur
under the default scrape policy:

```promql
realtime_num_requests_running{exported_namespace="inference", exported_pod="model-0", gateway_pod="gateway-0"}
```

The collector waits until its active remote-count source is initialized:
the snapshot must be published or, when the remote reader is enabled, the
pod must have been read at least once. Once remote counts have been read,
expired contributions are excluded at scrape time; the gauge can therefore
report only the local count under the same metric name. An initialized source
with no remote requests still produces a sample, including a zero total.

The gateway exports this gauge through a pod collector. At scrape
time, its running-request calculation adds the local atomic counter to fresh
remote contributions for ready, non-quarantined pods currently in the cache.
Pods without an IP or with Ready other than true, terminating pods, and
draining pods are omitted, matching the sync path's eligibility checks.
Quarantined pods are also omitted until the quarantine ends. Omission does
not mean zero load.
Removed pods and old model label combinations stop appearing on the next
scrape after the cache processes their removal or update.
A pod update removes and re-adds the cache entry, so a concurrent scrape can
temporarily omit the pod. Subsequent scrapes use the replacement's labels and
do not need another metric sync once the remote source is initialized.
A removed pod stops contributing even if some of its requests remain unfinished;
this drop does not mean those requests completed.

Collection performs only in-memory reads and does not depend on successful
engine metrics fetches or metric-record timestamps. Remote freshness uses the
active reader's age limit or the snapshot's per-contribution age limit; there
is no additional age limit on the combined estimate. When remote data expires,
the local count remains visible, including zero. Routing cache update and
freshness policies are unchanged.
Label values are cached per pod object and rebuilt when a pod update replaces
it. Each scrape still visits the cached pods, so collection work grows with
the pod count and repeats for each reporting gateway.

## ModelClaim Runtime Dashboard

### Required metrics

**Controller** (controller-manager `/metrics`, scraped by
`service_monitor_controller_manager.yaml`):

| Metric | Labels |
|--------|--------|
| `aibrix_modelclaim_desired_replicas` | `namespace`, `model` |
| `aibrix_modelclaim_ready_replicas` | `namespace`, `model` |
| `aibrix_modelclaim_activating` | `namespace`, `model` |
| `aibrix_modelclaim_activation_total` | `namespace`, `model`, `result` |
| `aibrix_modelclaim_no_ready_duration_seconds` | `namespace`, `model` |
| `aibrix_modelclaim_pool_policy_valid` | `namespace`, `deployment` |
| `aibrix_modelclaim_pool_policy_evaluations_total` | `namespace`, `pool`, `result`, `reason` |
| `aibrix_modelclaim_pool_policy_actions_total` | `namespace`, `pool`, `action`, `result`, `reason` |

**Runtime sidecar** (warm-pool `aibrix-runtime` `/metrics` on port `runtime`):

| Metric | Labels |
|--------|--------|
| `aibrix:modelclaim_models_resident` | scrape labels only (`namespace`, `pod`, `pool`) |
| `aibrix:modelclaim_kv_used_bytes` | `model` (+ scrape labels) |
| `aibrix:modelclaim_kv_total_bytes` | `model` (+ scrape labels) |
| `aibrix:modelclaim_hbm_peak_bytes` | `model` (+ scrape labels) |
| `aibrix:modelclaim_engine_state` | `phase` (+ scrape labels) |
| `aibrix:modelclaim_engine_restart_attempts_total` | `model` (+ scrape labels) |
| `aibrix:modelclaim_engine_restart_budget_exhausted_total` | `model` (+ scrape labels) |
| `aibrix:modelclaim_engine_re_adoptions_total` | `result` (+ scrape labels) |
| `aibrix:modelclaim_kv_limit_operations_total` | `model`, `result` (+ scrape labels) |
| `aibrix:modelclaim_kv_limit_requested_bytes` | `model` (+ scrape labels) |
| `aibrix:modelclaim_kv_limit_applied_bytes` | `model` (+ scrape labels) |
| `aibrix:modelclaim_lifecycle_operations_total` | `model`, `action`, `result` (+ scrape labels) |
| `aibrix:modelclaim_lifecycle_operation_duration_seconds` | `model`, `action`, `result` (+ scrape labels) |

Note the naming split: Go controller metrics use underscores
(`aibrix_modelclaim_*`); the Python runtime collector uses colons
(`aibrix:modelclaim_*`).

### Enable runtime scraping

```bash
# ServiceMonitor (attaches bounded `pool` label from claim.model.aibrix.ai/pool)
kubectl apply -f observability/monitor/service_monitor_modelclaim_runtime.yaml

# Sample warm pool includes a Service labeled aibrix.ai/metrics=modelclaim-runtime
kubectl apply -f samples/modelclaim/warm-runtime-pool.yaml
```

Dashboard variables cascade as **namespace → pool → pod → model**. The `pool`
label is produced by the ServiceMonitor relabel rule (Prometheus cannot use
`claim.model.aibrix.ai/pool` as a label name). The **Pool Policy Valid** tile
is keyed by `namespace`/`deployment` (not `pool`/`pod`/`model`), so it follows
only the `namespace` variable and reports the worst-case validity across
warm-pool Deployments in the selected namespace(s).

### Operational panels

- **Engine Operations** covers availability, engine state, recovery, and
  sleep/wake activity.
- **Pool Policy & KV Control** covers policy decisions, actions, and KV limits.

Operational labels use bounded values; detailed errors and identifiers remain
in logs and Kubernetes Events. No-ready duration is zero while an engine is
ready, and KV-limit gauges disappear when their model is removed.

## Phase 0 Performance Baseline Dashboard

`AIBrix_Phase0_Performance_Baseline_Dashboard.json` visualizes the opt-in,
strategy-independent Phase 0 performance collector (RFC #3751) and
scrape-time backend capacity.

### Enablement

1. Build or use a `gateway-plugins` image from the same revision as the
   dashboard. The v0.8.0 release predates the collector introduced through
   [#3903](https://github.com/vllm-project/aibrix/pull/3903). Enable the collector
   (`AIBRIX_PERF_COLLECTOR_ENABLED=true`; see
   [`pkg/plugins/gateway/ENV_VARS.md`](../../pkg/plugins/gateway/ENV_VARS.md)
   for `AIBRIX_PERF_COLLECTOR_SAMPLE_RATE`, `AIBRIX_PERF_COLLECTOR_PAIRED_VALIDATION`,
   and `AIBRIX_PERF_COLLECTOR_SINK_PATH`).
2. Scrape `gateway-plugins` `/metrics` with
   [`service_monitor_gateway_plugin.yaml`](../monitor/service_monitor_gateway_plugin.yaml).
   For Helm releases, follow the Service label and namespace settings in
   [Query Gateway Pod Outstanding Requests](#query-gateway-pod-outstanding-requests).
   Ensure the Prometheus instance discovers the ServiceMonitor and its
   Service's named metrics port.
3. Optionally apply the multi-resolution `1m`/`5m`/`1h`/`1d` recording rules
   for fast long-horizon queries and Thanos/Mimir retention:

```bash
kubectl apply -f observability/monitor/service_monitor_gateway_plugin.yaml
kubectl apply --server-side -f observability/monitor/prometheus_rules_phase0.yaml
```

The generated PrometheusRule exceeds the size limit of the
client-side last-applied annotation. Server-side apply avoids storing
the full rule document in that annotation.

**Telemetry → Auto** checks recording-rule and raw scrape coverage for each
observation cohort. It uses a rollup that covers all known Prometheus
installations, or the raw target union when it has wider coverage. If neither
contains all known installations, the cohort remains absent until a complete
view is available. **Recording rules** skips raw gateway
queries for the historical charts with recording rules. Choose this mode
for long time ranges when the necessary rollups have been retained.
The dashboard's Prometheus expressions include raw fallback and source coverage
checks. Configure the Grafana Prometheus datasource to use HTTP POST for query
requests. Keep the `aibrix:perf_*` rates, buckets, source coverage and scheduler-state
rollups, together with the capacity, GPU and reporting rollups at the chosen
resolution. The per-target canonical gateway and engine counters
are short-lived inputs to the recording rules and need not be retained in
the long-term store.
The route-aware completion rules take precedence over compatibility
rollups from the same recording installation. Disjoint legacy installations
remain additive. Clusterless rollups remain visible for cohorts without
overlapping cluster-labeled data. Model and serving selectors also discover
retained capacity and P/D-only models after their raw scrapes expire.
Keep the `*_bucket:rate*` rules to merge histograms across
series before computing percentiles. The recorded windows are `1m`, `5m`,
`1h`, and `1d`. The `15m` and `6h` live windows use raw gateway data.
Optional native engine and DCGM charts use their own scrapes and can use the
role and GPU rollups when available. The legacy P/D chart uses its own
scrape. The daily traffic panel plots hourly offered traffic with the rolling
24-hour peak and off-peak rates. The weekly
heatmap aligns 24 UTC hours across the selected interval and its six
preceding day offsets. The final hour is the hour containing the dashboard's
selected end. Blank cells indicate missing traffic data.

### Historical retention

The following configurable starting points follow RFC #3751's Phase 0
workload characterization proposal.

| Rollup window | Suggested retention |
| --- | --- |
| 1 minute | 7 days |
| 5 minutes | 30 days |
| 1 hour | 90 days |
| 1 day | 365 days |

Prometheus local retention applies to its whole TSDB. Give the rule
evaluator enough raw and canonical history for the longest window (for
example, two days). To store different resolutions for different periods in
Grafana Mimir, merge the
[`remote-write.example.yaml`](../phase0/remote-write.example.yaml) entries
into Prometheus and use the corresponding
[`mimir-runtime.example.yaml`](../phase0/mimir-runtime.example.yaml)
tenant retention overrides. Configure the actual endpoint, authentication,
tenant routing and runtime configuration path for the installation. The
example's optional raw tenant retains eight days for raw fallback and the
weekly grid. Each window's metrics are routed to exactly one retention tenant.

Enable [Mimir tenant federation](https://grafana.com/docs/mimir/latest/manage/secure/authentication-and-authorization/)
and configure the dashboard's Prometheus datasource to query the authorized
tenants `phase0-raw|phase0-1m|phase0-5m|phase0-1h|phase0-1d` through the
authenticated query endpoint. Keep the deployment's HA group identity
separate from the retention tenant and the Kubernetes `cluster`.
If Mimir's HA tracker is enabled, configure its HA labels to match the
Prometheus installation and replica labels, for example in the Mimir
configuration:

```yaml
distributor:
  ha_tracker:
    enable_ha_tracker: true
limits:
  accept_ha_samples: true
  ha_cluster_label: prometheus
  ha_replica_label: prometheus_replica
```

Use the actual replica label (`prometheus_replica` or `__replica__`) consistently
for each installation. The example runtime retention overrides can also be
used with Mimir HA deduplication disabled and the dashboard's query-time
deduplication. See the [Mimir HA deduplication configuration guide](https://grafana.com/docs/mimir/latest/configure/configure-high-availability-deduplication/).
Operators can run the dashboard against a single Prometheus when different
per-resolution retention periods are unnecessary.

The generated artifacts use the query sources in `observability/phase0`.
From the repository root, regenerate them with
`python3 observability/phase0/phase0_queries.py` and
`python3 observability/phase0/dashboard.py`. Both accept `--check` to
verify the published files against their sources.

From the repository root, run `python3 test/observability/phase0_promql.py`
with `promtool` on PATH to check the recording rules and dashboard queries
against raw and recorded Prometheus fixtures.

### Aggregation and Label Notes

- **Scrape identity.** Keep a distinct, stable `cluster` label on each
  cluster's series in a shared datasource. Preserve the optional RFC
  `region` and `vdc` labels consistently on raw and archived series.
  The dashboard groups and filters by all three geography labels.
  Counters use one scrape stream per `(cluster, region, vdc, instance)` when
  it covers the window. Streams with actual samples near both window
  boundaries take precedence over partial streams. The freshness tolerance is
  60 seconds, including for remote writers that stop without stale markers. Among those
  streams, the queries prefer the supplied ServiceMonitor's existing
  `service` label (`aibrix-gateway-plugins` or `gateway-plugins`) with
  `endpoint="metrics"`, or an existing
  `aibrix_phase0_scrape="primary"` tag. The supplied manifest preserves its
  target labels across the upgrade. Keep `instance` stable across discovery
  jobs and keep their `job`, `service`, or `endpoint` labels distinct.
  When no eligible stream covers the entire window, the rules can stitch
  the gateway's canonical cumulative counter across scrape handoffs. The
  canonical rules sample at 15 seconds; the raw dashboard fallback resamples
  at 15 seconds for short windows and one minute for longer windows.
  Historical windows can still use data after a gateway has stopped.
- **Prometheus HA.** The queries elect one raw scrape per target when replicas
  are exposed with `prometheus_replica` or `__replica__`. The dashboard deduplicates
  replicas within the `prometheus` installation identity and combines additive
  rollups from installations with disjoint targets. Preserve that identity on
  the raw and archived series from each installation. Recordings with an empty
  `prometheus` label represent a cluster-wide evaluator that sees all targets
  and take precedence for overlapping cohorts when their source coverage is
  complete. New rollups retain per-window `observed_prometheus` scope markers
  so a partial central evaluator can fall back to complete named archives.
  Older central archives use the cluster-wide meaning of their empty installation
  label. Each scope marker carries complete/incomplete evidence for its own
  recording replica and observation tuple. When reducing labels, any explicit
  incomplete marker keeps the source incomplete. The dashboard checks the actual
  sample timestamps with a 60-second tolerance for 30-second rule groups and a
  six-minute tolerance for the five-minute rule groups. Evaluate cluster-wide
  rollups after target deduplication when separate installations have overlapping
  target sets.
  Ratios select a source with the required operands for each cohort. A
  complete numerator and denominator on an HA replica take precedence over
  a denominator-only replica before zero-filling optional observations. Histogram
  queries require `+Inf` and all observed bucket boundaries from one replica
  per recording installation before combining installations. Among eligible
  replicas, selection uses the freshest capacity marker, or the retained
  capacity or arrival rollup for older data. Use datasource HA deduplication for custom replica labels,
  archives without any of these rollups, or continuity across gaps in
  replica coverage.
- **Replica capacity.** The dashboard counts the union of eligible backends
  from `aibrix_gateway_backend_ready`, keyed by geography, backend namespace,
  backend pod, UID and model. The query chooses one serving tuple per Pod
  using the most complete labels, and computes readiness across all
  observers of that Pod. For duplicate scrapes of a gateway, the latest
  capacity-reporting snapshot establishes the current backend set and device
  allocations, including when a pool has disappeared or its device allocation
  is unavailable. A live empty snapshot across all known origins supersedes
  historical capacity. With older gateways,
  their largest reported count is compared with the upgraded gateways'
  union per serving pool. The larger value is a capacity lower bound
  during the rollout. Across distinct Prometheus installations, the raw
  Pod union must cover the known capacity installations. When raw coverage
  is incomplete, a compatible recording can supply capacity. Recorded
  capacity can use a cluster-wide evaluator or one compatible installation.
  Capacity rules retain the named raw installations observed by the
  evaluator per serving pool to detect partial cluster-wide evaluations
  after the raw data expires. Per-rate-window capacity and device utilization
  require reporter coverage throughout the window. Auto uses compatible
  archived averages when raw reporter coverage is partial. Independent
  per-installation capacity counts provide a lower bound when Pod identity
  overlap is unknown.
- **GPU efficiency.** `aibrix_gateway_backend_gpu_devices` reports declared
  full NVIDIA allocations for single-pod HTTP-serving replicas on inspected
  nodes with conventional exclusive GPU resources. Ready GPU capacity uses the
  deduplicated backend identities. Sharing/MIG indicators (including device
  replicas, shared SKU names and single MIG strategy), mixed partition
  allocations, Ray and StormService distributed leaders and UUIDs mapped to
  multiple pods make physical GPU attribution unavailable. When the Node GET
  cache is loading, expired or denied, GPU efficiency is omitted until
  allocation information is available. A positive observation
  from a legacy gateway without per-Pod identities also makes the pool's
  GPU allocation incomplete. Auto uses the raw physical backend union when
  it covers the known traffic and capacity installations for the pool. A
  complete archived capacity can cover a narrower raw view when the observed
  raw allocations are known. For recorded-only efficiency, use a cluster-wide capacity
  recording or a single recording group covering the matching traffic.
  Independently aggregated capacity counts cannot reveal which backends
  overlapped, so ambiguous denominators stay absent. Output tokens and
  successful routed completions use the average ready allocated GPU count
  over the selected rate window. `aibrix_perf_routed_output_tokens_total`
  tracks successful output usage with a target Pod and provides the
  attributable numerator for pools with unknown serving labels. Legacy
  usage counters contribute to GPU efficiency when their serving metadata
  establishes attribution. Ambiguous mixed-version output coverage is omitted.
  P/D Gateway completions and output tokens use decode capacity, while
  engine prefill token throughput and verified successful prefill completions
  use prefill capacity.
- **P/D capacity.** The capacity panel shows prefill, decode and encode
  separately. Routed P/D completions carry the decode pod's serving labels,
  so the load ratio uses the decode pool. Aggregated completions use their
  aggregated pool. Both divide by the average capacity over the request rate
  window. The average counts an interval as zero when a gateway is reporting
  and the pool is absent. The P/D prefill chart sums all backend and adapter
  counters on the selected Gateway scrape. The role breakdown joins vLLM
  `prompt_tokens_total`, `generation_tokens_total`, and
  `request_queue_time_seconds_bucket`, or SGLang `realtime_tokens_total`
  and `queue_time_seconds_bucket`, to the observed backend's Kubernetes
  namespace, pod and model. SGLang tokenizer token counters provide a
  per-pod fallback when scheduler counters are unavailable. Independent DP
  ranks contribute once, with streaming and token-mode partitions preserved.
  Prefill throughput is prompt tokens/s, including cached prompt tokens.
  Prefill QPS/GPU uses vLLM successful terminal reasons `stop` and
  `length`. SGLang's processed-request counter contains other terminal outcomes,
  so its prefill success rate remains unavailable.
  The canonical engine counters retain the Pod UID, role and serving labels
  across Pod replacement. The ready P:D replica ratio divides the selected
  prefill fleet by the decode fleet at model and engine scope.
  Engine fields without a supporting scrape remain absent.
- **Request and usage scope.** Offered traffic and terminal outcomes are
  comparable at model and cluster scope. Outcomes without a final target
  use model and cluster scope, including P/D prefill failures before decode
  target assignment. Legacy requests with unknown routing appear separately.
  Legacy successful requests with unknown configuration can
  contribute to load when they match a ready pool. Mean input and output
  lengths use the sum and count from the
  same usage observations. Input and output size buckets are grouped without
  LoRA adapter labels and support mergeable P50/P90/P95/P99 distributions.
  Means and observation-count rollups use the matching sums and counts;
  bucket-derived extrema are approximate and exact extrema require the
  underlying request observations. Prefix
  hit ratio uses input tokens with cache reporting. Coverage shows zero for
  observed eligible traffic without the field and leaves idle intervals empty.
  Direct engine-native mean ITL is eligible for multi-candidate requests;
  generation-duration fallback requires a single candidate. A known output
  length of zero or one has no inter-token interval.
- **Latency measurements.** Engine-native TTFT starts at engine scheduling.
  Gateway-observed TTFT starts at dispatch and includes intervening queue and
  transport time. Gateway-observed TPOT can be biased low by multi-token SSE
  chunks or proxy coalescing. With paired validation enabled, the ratio and
  MAPE use requests with both TPOT observations and a positive native value.
  The base and extended E2E and generation histograms use separate names
  and share one observation snapshot per scrape. Per-target coherence checks
  protect mixed-version high bucket aggregation. Each stored bucket family
  has one schema. The per-pool charts use higher bounds when the legacy-only
  observations all fit in the shared 150-second bucket and modern data is
  coherent. Mixed pools with unresolved overflow use the common bounds.
- **Optional engine and GPU scrapes.** Scrape the engine `/metrics`
  endpoint, for example with
  [`service_monitor_vllm.yaml`](../monitor/service_monitor_vllm.yaml).
  Adapt the monitor's namespace, Service selector and named port to the
  deployment. Enable SGLang's `--enable-metrics` for its native signals.
  The vLLM engine baseline displays request TPOT and per-token ITL from separate
  histograms, converting seconds to milliseconds. The measured concurrency
  curve joins the engine to its serving pool and groups one-minute output
  token rates only when the running-request bucket stays stable over that
  minute. Data-parallel ranks contribute once per replica. The curve retains
  rate sums and replica-observation counts at each configured resolution.
  Engine-only vLLM scrapes without pod identity can appear under unknown
  serving labels when serving filters are All. The Gateway in-flight
  estimate has its own chart. Running and waiting request charts retain
  window averages; KV usage retains sums and observation counts, with SGLang
  DP pools weighted by their available token capacity within each replica.
  DCGM Exporter 4.9+ provides `DCGM_FI_DEV_GPU_UTIL_RATIO` and
  `DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO`. Older device percentages use
  `DCGM_FI_DEV_GPU_UTIL` divided by 100 and older profiling ratios use
  `DCGM_FI_PROF_GR_ENGINE_ACTIVE`. Physical-device charts select valid
  device values before profiling fallbacks, with valid ratios in [0,1].
  The serving pool utilization chart requires DCGM `namespace`, `pod` and
  `UUID` labels and exclusive ready GPU attribution. Shared/per-process
  ratios exceeding one and incomplete physical-device mappings are omitted.
