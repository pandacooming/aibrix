# Copyright 2026 The Aibrix Team.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import re
from pathlib import Path
from textwrap import wrap

cluster = ["cluster", "region", "vdc"]
dims = ["model", "serving_config", "gpu_type", "engine", "deployment_mode"]
pool = cluster + dims
endpoint = cluster + ["instance"]
prometheus_source = ["prometheus", "prometheus_replica", "__replica__"]
scrape = (
    endpoint
    + ["job", "service", "endpoint", "aibrix_phase0_scrape"]
    + prometheus_source
)
pod_id = cluster + ["model", "backend_namespace", "backend_pod", "backend_uid"]
pod_tuple = pool + ["backend_namespace", "backend_pod", "backend_uid"]
arr = ["model", "lora_adapter"]
complete = dims + ["lora_adapter", "status", "route_state"]
token = dims + ["lora_adapter", "token_type"]
field = ["model", "field", "source", "status"]
curve = dims + ["source", "concurrency_bucket"]
windows = ("1m", "5m", "1h", "1d")
histograms = {
    "gateway_e2e_ms": dims,
    "gateway_queue_wait_ms": dims,
    "engine_queue_wait_ms": dims,
    "ttft_ms": dims + ["source"],
    "tpot_ms": dims + ["source"],
    "prefill_ms": dims,
    "generation_ms": dims,
    "request_usage_tokens": dims + ["token_type"],
}
tail_metrics = ("gateway_e2e_ms", "generation_ms")
tail_high_bounds = "(300000|600000)([.]0+)?"
gateway_anchors = (
    "_gateway_capacity_reporting",
    "_perf_requests_arrived_total",
    "_gateway_ready_replicas",
)
records = {
    "requests_arrived": ("requests_arrived_total", arr),
    "requests_completed_by_route": ("requests_completed_total", complete),
    "tokens": ("tokens_total", token),
    "routed_output_tokens": ("routed_output_tokens_total", dims),
    "token_usage_sum": ("request_usage_tokens_sum", token),
    "token_usage_count": ("request_usage_tokens_count", token),
    "field_observation": ("field_observation_total", field),
    "collector_dropped_records": ("collector_dropped_records_total", ["reason"]),
    "paired_tpot_total": ("paired_tpot_ms_total", dims + ["source"]),
    "paired_relative_error_sum": ("paired_tpot_relative_error_sum", dims),
    "paired_relative_error_count": ("paired_tpot_relative_error_count", dims),
    **{
        name + "_bucket": (name + "_bucket", labels + ["le"])
        for name, labels in histograms.items()
    },
    **{
        name + "_" + component: (name + "_" + component, labels)
        for name, labels in histograms.items()
        if name != "request_usage_tokens"
        for component in ("sum", "count")
    },
    **{
        name + "_sum": (name + "_sum", curve)
        for name in ("concurrency_ttft_ms", "concurrency_tpot_ms")
    },
    **{
        name + "_count": (name + "_count", curve)
        for name in ("concurrency_ttft", "concurrency_tpot")
    },
    "concurrency_running_sum": ("concurrency_running_sum", curve),
}


def names(labels):
    return ", ".join(labels)


def agg(op, labels, vector):
    return f"{op} by ({names(labels)}) ({vector})"


def select(metric, filters):
    return metric + ("{" + names(filters) + "}" if filters else "")


def scope(filters, labels):
    return tuple(x for x in filters if re.match(r"\w+", x)[0] in labels)


def rec(name, win):
    return "aibrix:perf_" + name + ":rate" + win


def source_name(name, win):
    return f"aibrix:perf_{name}:source{win}"


def source_scope(vector, labels):
    keys = cluster + labels
    sources = agg("group", keys + ["prometheus"], vector)
    return agg(
        "group",
        keys + ["observed_prometheus"],
        f'label_replace({sources}, "observed_prometheus", "$1", "prometheus", "(.+)")',
    )


def counter_scope(metric, labels, win, choice, filters=()):
    if "le" in labels:
        filters = (*filters, 'le="+Inf"')
        labels = [label for label in labels if label != "le"]
    series = select("aibrix_perf_" + metric, ('prometheus!=""', *filters))
    keys = scrape + labels
    observed = agg("group", keys, f"count_over_time({series}[{win}]) >= 2")
    # Both the elected gateway stream and the metric itself must still cover
    # the observation. Report zero for observed but incomplete installations.
    fresh = fresh_reporting([series], keys)
    window_covered = f"({observed}) * on ({names(scrape)}) group_left () (({choice}) >= bool 200000000)"
    complete = f"({window_covered}) * on ({names(keys)}) ({fresh} or (0 * {observed}))"
    named = (
        f'label_replace({complete}, "observed_prometheus", "$1", "prometheus", "(.+)")'
    )
    return agg("min", cluster + labels + ["observed_prometheus"], named)


def incomplete_routed_output(filters, win, *, prefix="aibrix", choice=None):
    region = scope(filters, cluster)
    keys = scrape + dims
    ambiguous = (*filters, 'serving_config=~"|unattributed"', 'gpu_type=~"|unknown"')
    total = select(prefix + "_perf_tokens_total", (*ambiguous, 'token_type="output"'))
    routed = select(prefix + "_perf_routed_output_tokens_total", ambiguous)
    total_samples = agg("max", keys, f"count_over_time({total}[{win}]) >= 2")
    active_tokens = agg("sum", keys, f"rate({total}[{win}])")
    total_samples = match("and", keys, total_samples, f"({active_tokens}) > 0")
    routed_samples = agg("max", keys, f"count_over_time({routed}[{win}]) >= 2")
    comparable = f"({routed_samples}) >= ({total_samples})"
    missing = match("unless", keys, total_samples, comparable)
    # Old route-aware emitters that observed only unrouted completions could
    # not have contributed routed output during this window.
    completed = prefix + "_perf_requests_completed_total"
    unrouted = select(
        completed, (*ambiguous, 'status="success"', 'route_state="unrouted"')
    )
    possible = select(
        completed, (*ambiguous, 'status="success"', 'route_state!="unrouted"')
    )
    unrouted_only = match(
        "unless",
        keys,
        agg("group", keys, f"rate({unrouted}[{win}]) > 0"),
        agg("group", keys, f"count_over_time({possible}[{win}]) > 0"),
    )
    missing = match("unless", keys, missing, unrouted_only)
    choice = choice or gateway_choice(win, region, prefix=prefix)
    return agg("group", pool, match("and", scrape, missing, choice))


def compatible_name(stem, kind, win):
    return f"aibrix:perf_{stem}_bucket:{kind}_rate{win}"


def tail_name(stem):
    return stem.removesuffix("_ms") + "_extended_ms"


def ratio(numerator, denominator, *, zero=False):
    if zero:
        numerator = f"({numerator} or (0 * {denominator}))"
    return f"{numerator} / ({denominator} > 0)"


def match(kind, labels, left, right):
    return f"({left} {kind} on ({names(labels)}) {right})"


def scrape_window_samples(selectors, window, offset=""):
    counts = [
        agg("max", scrape, f"count_over_time({selector}[{window}]{offset})")
        for selector in selectors
    ]
    # An anchor with one sample cannot shadow a usable older metric.
    return " or ".join(f"({count} >= 2)" for count in counts)


def choose_scrape(eligible, reporting, baseline, preferred=None):
    """Prefer complete live coverage and use primary priority within that class."""
    covered = match("and", scrape, reporting, baseline)
    tiers = [f"200000000 * {covered}", f"100000000 * {reporting}"]
    if preferred:
        tiers.insert(0, f"300000000 * {match('and', scrape, preferred, covered)}")
    # Prometheus samples have millisecond timestamps. Even a full day's
    # samples fit below one tier, so sample counts break ties within a tier.
    priorities = " or ".join(tiers + [f"0 * ({eligible})"])
    score = f"({eligible}) + on ({names(scrape)}) ({priorities})"
    return f"topk by ({names(endpoint)}) (1, {score})"


def gateway_samples(window, filters=(), *, offset="", prefix="aibrix"):
    return scrape_window_samples(
        [select(prefix + metric, filters) for metric in gateway_anchors], window, offset
    )


def fresh_reporting(selectors, labels, offset=""):
    # A stopped remote writer may leave samples visible through the default
    # five-minute lookback. Compare actual timestamps at each boundary.
    delay = offset.removeprefix(" offset ") or "0"
    timestamps = " or ".join(
        f"(timestamp({selector}{offset}) >= (time() - {delay} - 60))"
        for selector in selectors
    )
    return agg("group", labels, timestamps)


def gateway_choice(window, filters=(), *, offset="", prefix="aibrix"):
    """Choose one scrape of each gateway for the complete observation window."""
    eligible = gateway_samples(window, filters, offset=offset, prefix=prefix)
    presence = '__name__=~"' + prefix + "(" + "|".join(gateway_anchors) + ')"'

    def reporting_at(when, extra=()):
        return fresh_reporting([select("", (presence, *filters, *extra))], scrape, when)

    # Heatmap targets offset the entire query by whole days. Append the
    # one-hour traffic window to that offset for their baseline lookup.
    baseline = reporting_at((offset or " offset ") + window)
    current = reporting_at(offset)
    # The ServiceMonitor has these discovery labels even before Phase 0.
    service_monitor = reporting_at(
        offset, ('service=~"(aibrix-)?gateway-plugins"', 'endpoint="metrics"')
    )
    explicit = reporting_at(offset, ('aibrix_phase0_scrape="primary"',))
    preferred = f"({service_monitor} or {explicit})"
    return choose_scrape(eligible, current, baseline, preferred)


def gateway_handoff(window, filters=(), *, offset="", prefix="aibrix", choice=None):
    choice = choice or gateway_choice(window, filters, prefix=prefix, offset=offset)
    alternatives = agg(
        "count",
        endpoint,
        gateway_samples(window, filters, offset=offset, prefix=prefix),
    )
    return match("and", endpoint, f"(({choice}) < 200000000)", f"({alternatives} > 1)")


def current_gateway_choice(filters=(), *, prefix="aibrix"):
    anchors = select(
        "", (*filters, '__name__=~"' + prefix + "(" + "|".join(gateway_anchors) + ')"')
    )
    timestamps = agg("max", scrape, f"timestamp({anchors})")
    return f"topk by ({names(endpoint)}) (1, {timestamps})"


def canonical_name(metric):
    return "aibrix:gateway_counter_" + metric


def canonical_counter(metric, labels, filters=(), *, prefix="aibrix", choice=None):
    choice = choice or current_gateway_choice(scope(filters, cluster), prefix=prefix)
    return agg(
        "max",
        endpoint + labels,
        match("and", scrape, select(prefix + "_perf_" + metric, filters), choice),
    )


def stitch_step(window):
    if window.startswith("$"):
        return "${phase0_step}"
    return "15s" if window in ("1m", "5m") else "1m"


def counter(
    metric,
    labels,
    window,
    filters=(),
    *,
    choice=None,
    handoff=None,
    prefix="aibrix",
    offset="",
    per_target=False,
):
    region = scope(filters, cluster)
    recorded = choice is not None
    choice = choice or gateway_choice(window, region, prefix=prefix, offset=offset)
    handoff = handoff or gateway_handoff(
        window, region, offset=offset, prefix=prefix, choice=choice
    )
    rate = f"rate({select(prefix + '_perf_' + metric, filters)}[{window}]{offset})"
    direct = agg("sum", endpoint + labels, match("and", scrape, rate, choice))
    # The canonical counter retains the gateway's identity across scrape jobs.
    # Restrict this path to handoffs where no single stream spans the window.
    if recorded:
        continuous = select(canonical_name(metric), filters) + f"[{window}]{offset}"
    else:
        canonical = canonical_counter(metric, labels, filters, prefix=prefix)
        continuous = f"({canonical})[{window}:{stitch_step(window)}]{offset}"
    stitched = match("and", endpoint, f"rate({continuous})", handoff)
    return agg(
        "sum",
        (endpoint if per_target else cluster) + labels,
        f"({stitched} or {direct})",
    )


def compatible_base_buckets(legacy, extended, identity, *filters):
    # The extended histogram includes every common legacy boundary. Recover
    # these buckets for a target or archive replica with only extended data,
    # before aggregating independent targets or recording groups.
    common = extended(*filters, f'le!~"{tail_high_bounds}"')
    fallback = match("unless", identity, common, legacy('le="+Inf"'))
    return f"({legacy(*filters)} or {fallback})"


def skewed_tail(legacy, extended, identity):
    matcher = 'le=~"([+]Inf|150000([.]0+)?)"'

    def common(read):
        buckets = f'label_replace({read(matcher)}, "bucket_bound", "$1", "le", "(150000)([.]0+)?")'
        buckets = f'label_replace({buckets}, "bucket_bound", "+Inf", "le", "[+]Inf")'
        return agg("max", identity + ["bucket_bound"], buckets)

    disagreement = f"abs({common(legacy)} - {common(extended)}) > 0.000000001"
    return agg("group", identity, disagreement)


def coherent_extended(legacy, extended, identity, *filters):
    return match(
        "unless", identity, extended(*filters), skewed_tail(legacy, extended, identity)
    )


def normal_bucket(stem, legacy, extended, *, invalid=None):
    """Only merge high buckets if the legacy-only traffic is below 150 seconds."""
    shared = 'le=~"150000([.]0+)?"'
    both = 'le=~"([+]Inf|150000([.]0+)?)"'

    def difference(old, new):
        # Sum signed contributions to keep unmatched legacy-only or
        # extended-only observations without repeating an operand.
        positive = f'label_replace({old}, "tail_family", "base", "", ".*")'
        negative = f'label_replace(-({new}), "tail_family", "extended", "", ".*")'
        return agg("sum", pool, f"{positive} or {negative}")

    # +Inf contributes positively and the highest common finite bound
    # negatively. The result is the overflow count for a histogram.
    sign = " or ".join(
        f'label_replace(vector({value}), "bound_sign", "{bound}", "", ".*")'
        for value, bound in ((1, "+Inf"), (-1, "150000"))
    )

    def overflow(read):
        bounds = (
            f'label_replace({read(both)}, "bound_sign", "$1", "le", "(150000)([.]0+)?")'
        )
        bounds = f'label_replace({bounds}, "bound_sign", "+Inf", "le", "[+]Inf")'
        return agg("sum", pool, f"({bounds}) * on (bound_sign) group_left () ({sign})")

    safe = f"abs({difference(overflow(legacy), overflow(extended))}) <= 0.000000001"
    below = f"({difference(legacy(shared), extended(shared))}) >= -0.000000001"
    # Prometheus normalizes bucket labels such as 300000 to 300000.0.
    high = extended(f'le=~"{tail_high_bounds}"')
    high = f'label_replace({high}, "bucket_bound", "$1", "le", "{tail_high_bounds}")'
    high = agg("sum", pool + ["bucket_bound"], high)
    high = f'label_replace({high}, "le", "$1", "bucket_bound", "(.+)")'
    merged = match(
        "and", pool, f"({high} + on ({names(pool)}) group_left () ({below}))", safe
    )
    if invalid is not None:
        merged = match("unless", pool, merged, invalid)
    return agg("sum", pool + ["le"], f"{legacy()} or {merged}")


def fresh_gauge(metric, filters=()):
    series = select(metric, filters)
    return f"({series} and ignoring (__name__) (timestamp({series}) >= time() - 60))"


def gateway_gauge(metric, filters=()):
    series = select(metric, filters)
    prefix = metric.split("_gateway_", 1)[0]
    region = scope(filters, cluster)
    # A capacity-reporting sample denotes a whole gateway snapshot, including
    # an empty backend set or a Pod whose GPU allocation is unavailable.
    # Select the latest snapshot, not the latest sample of the requested
    # gauge, so an older scrape cannot resurrect a missing value.
    snapshots = select(
        "",
        (
            *region,
            f'__name__=~"{prefix}_gateway_(capacity_reporting|ready_replicas|backend_ready)"',
        ),
    )
    latest = agg("max", endpoint, f"timestamp({snapshots})")
    selected = f"(timestamp({series}) == on ({names(endpoint)}) group_left () {latest}) >= time() - 60"
    return f"({series} and ignoring (__name__) ({selected}))"


def backend_tuples(filters=(), *, prefix="aibrix"):
    """Elect one serving tuple per Pod across fresh gateway snapshots."""
    metric = prefix + "_gateway_backend_ready"
    region = scope(filters, cluster + ["model"])
    observed = agg("max", pod_tuple, gateway_gauge(metric, region))
    completeness = []
    for key, fallback in (
        ("serving_config", "unattributed"),
        ("gpu_type", "unknown"),
        ("engine", "unknown"),
    ):
        valid = fresh_gauge(metric, (*region, f'{key}!=""', f'{key}!="{fallback}"'))
        completeness.append(f"({agg('group', pod_tuple, valid)} or (0 * {observed}))")
    score = " + ".join(completeness)
    winner = f"(0 * topk by ({names(pod_id)}) (1, 2 * ({score}) + {observed}) + 1)"
    if filters != region:
        selected = agg("group", pod_tuple, fresh_gauge(metric, filters))
        winner = match("and", pod_tuple, winner, selected)
    return winner, observed


def ready_backends(filters=(), *, prefix="aibrix"):
    """Union eligible backend readiness across independent gateway observers."""
    winner, observed = backend_tuples(filters, prefix=prefix)
    available = agg("max", pod_id, observed)
    return f"{winner} * on ({names(pod_id)}) group_left {available}"


def legacy_ready_capacity(filters=(), *, prefix="aibrix"):
    marker = gateway_gauge(
        prefix + "_gateway_capacity_reporting", scope(filters, cluster)
    )
    legacy = agg(
        "max",
        pool + ["instance"],
        gateway_gauge(prefix + "_gateway_ready_replicas", filters),
    )
    return agg("max", pool, match("unless", endpoint, legacy, marker))


def ready_capacity(filters=(), *, prefix="aibrix", backends=None):
    modern = agg("sum", pool, backends or ready_backends(filters, prefix=prefix))
    legacy = legacy_ready_capacity(filters, prefix=prefix)
    # During rollout we know the union of upgraded views and each old view's
    # size. Their maximum is a lower bound, including on partially upgraded pools.
    new = f'label_replace({modern}, "capacity_source", "pod", "", ".*")'
    old = f'label_replace({legacy}, "capacity_source", "legacy", "", ".*")'
    return agg("max", pool, f"{new} or {old}")


physical_pod = cluster + ["backend_namespace", "backend_pod", "backend_uid"]
engine_pod = cluster + ["namespace", "pod", "model"]


def unique_gpu_capacity(filters=(), *, prefix="aibrix", backends=None):
    region = scope(filters, cluster)
    all_pods = backends or ready_backends(region, prefix=prefix)
    unique_pod = f"{agg('count', physical_pod, all_pods)} == 1"
    devices = agg(
        "max",
        pod_id,
        gateway_gauge(
            prefix + "_gateway_backend_gpu_devices", scope(filters, cluster + ["model"])
        ),
    )
    exclusive = match("and", physical_pod, all_pods, unique_pod)
    shared_sku = agg(
        "group",
        pod_tuple,
        select(
            prefix + "_gateway_backend_ready",
            (*region, 'gpu_type=~".*(-shared|-mig).*"'),
        ),
    )
    exclusive = match("unless", physical_pod, exclusive, shared_sku)
    counted = match("and", pod_id, exclusive, devices)
    # Older collectors can expose shared slots as GPU devices. A physical
    # device UUID reported under multiple pods is direct evidence of sharing.
    dcgm = dcgm_assignments(region)
    shared_device = f"({agg('count', cluster + ['UUID'], dcgm)} > 1)"
    shared_pods = match("and", cluster + ["UUID"], dcgm, shared_device)
    shared_pods = f'label_replace(label_replace({shared_pods}, "backend_namespace", "$1", "namespace", "(.+)"), "backend_pod", "$1", "pod", "(.+)")'
    known = match(
        "unless",
        cluster + ["backend_namespace", "backend_pod"],
        counted,
        agg("group", cluster + ["backend_namespace", "backend_pod"], shared_pods),
    )
    # Apply serving-pool filters after electing metadata and checking sharing.
    selected = fresh_gauge(prefix + "_gateway_backend_ready", filters)
    scoped = agg("group", pod_tuple, selected)
    known = match("and", pod_tuple, known, scoped)
    ready_gpus = agg(
        "sum", pool, f"({known}) * on ({names(pod_id)}) group_left {devices}"
    )
    observed = agg("sum", pool, known)
    capacity = ready_capacity(filters, prefix=prefix)
    complete = f"({observed}) == on ({names(pool)}) ({capacity})"
    # A positive legacy view has no identities from which to prove GPU coverage.
    legacy_unknown = f"({legacy_ready_capacity(filters, prefix=prefix)}) > 0"
    return match(
        "unless", pool, match("and", pool, ready_gpus, complete), legacy_unknown
    )


def pod_metadata(filters=(), *, backends=None, prefix="aibrix"):
    region = scope(filters, cluster)
    selected = backends or backend_tuples(region, prefix=prefix)[0]
    eligible = agg(
        "group", pod_tuple, fresh_gauge(prefix + "_gateway_backend_ready", filters)
    )
    selected = match("and", pod_tuple, selected, eligible)
    renamed = f'label_replace(label_replace({selected}, "namespace", "$1", "backend_namespace", "(.+)"), "pod", "$1", "backend_pod", "(.+)")'
    logical = agg("group", pool + ["namespace", "pod", "backend_uid"], renamed)
    unique = f"{agg('count', engine_pod, logical)} == 1"
    return match("and", engine_pod, logical, unique)


native_snapshots = {
    "vllm:prompt_tokens_total": [],
    "vllm:generation_tokens_total": [],
    "vllm:request_success_total": ["finished_reason"],
    "vllm:request_queue_time_seconds_bucket": ["le"],
    "vllm:num_requests_running": [],
    "vllm:num_requests_waiting": [],
    "vllm:kv_cache_usage_perc": [],
    "sglang:prompt_tokens_total": ["is_streaming"],
    "sglang:generation_tokens_total": ["is_streaming"],
    "sglang:realtime_tokens_total": ["mode"],
    "sglang:queue_time_seconds_bucket": ["le"],
    "sglang:num_running_reqs": [],
    "sglang:num_queue_reqs": [],
    "sglang:token_usage": [],
    "sglang:max_total_num_tokens": [],
}
native_state_metrics = {
    "running": ("vllm:num_requests_running", "sglang:num_running_reqs"),
    "waiting": ("vllm:num_requests_waiting", "sglang:num_queue_reqs"),
    "kv": ("vllm:kv_cache_usage_perc", "sglang:token_usage"),
}
pd_metrics = {
    "pd_prefill_tokens": (
        "vllm:prompt_tokens_total",
        "sglang:prompt_tokens_total",
        "sglang:realtime_tokens_total",
    ),
    "pd_decode_tokens": (
        "vllm:generation_tokens_total",
        "sglang:generation_tokens_total",
        "sglang:realtime_tokens_total",
    ),
    "pd_prefill_requests": ("vllm:request_success_total",),
    "pd_queue_seconds_bucket": (
        "vllm:request_queue_time_seconds_bucket",
        "sglang:queue_time_seconds_bucket",
    ),
}
concurrency_buckets = (
    (0, 4, "<=4"),
    (5, 8, "5-8"),
    (9, 16, "9-16"),
    (17, 32, "17-32"),
    (33, 64, "33-64"),
    (65, 128, "65-128"),
    (129, None, "129+"),
)


def native_snapshot_name(metric, by_source=False):
    name = "aibrix:engine_counter_" + metric.replace(":", "_")
    return name + (":by_source" if by_source else "")


def native_snapshot(
    metric,
    filters=(),
    *,
    choice=None,
    prefix="aibrix",
    by_source=False,
    metric_filters=(),
    metadata_record=None,
):
    region = scope(filters, cluster)
    kind = metric.split(":")[0]
    native_model = tuple(
        f.replace("model", "model_name", 1) for f in scope(filters, ["model"])
    )
    engine_filters = (
        *region,
        *native_model,
        'model_name!=""',
        'namespace!=""',
        'pod!=""',
    )
    # vLLM labels terminal failures and aborts on the same counter.
    if metric == "vllm:request_success_total":
        engine_filters += ('finished_reason=~"stop|length"',)
    if (
        kind == "sglang"
        and metric in native_state_metrics["running"] + native_state_metrics["waiting"]
    ):
        # SGLang exports aggregate and per-priority counts together.
        engine_filters += ('priority=""',)
    series = select(metric, (*engine_filters, *metric_filters))
    if choice is None:
        # Choose a scrape which actually has this metric. For a histogram,
        # keep every bucket from the same selected scrape.
        anchors = select(
            metric,
            (
                *engine_filters,
                *metric_filters,
                *(('le="+Inf"',) if metric.endswith("_bucket") else ()),
            ),
        )
        ts = agg("max", scrape, f"timestamp({anchors})")
        choice = f"topk by ({names(endpoint)}) (1, {ts})"
    selected = match("and", scrape, series, choice)
    gauges = sum(native_state_metrics.values(), ()) + ("sglang:max_total_num_tokens",)
    max_age = 30 if metric in gauges else 60
    selected = f"({selected}) and ignoring (__name__) (timestamp({series}) >= time() - {max_age})"
    rank = "engine" if kind == "vllm" else "dp_rank"
    renamed = f'label_replace(label_replace({selected}, "engine_rank", "$1", "{rank}", "(.*)"), "model", "$1", "model_name", "(.+)")'
    # SGLang TP/PP/EP replicas of one DP pool describe the same work.
    # Retain independent DP ranks and streaming/mode partitions.
    keys = engine_pod + ["engine_rank"] + native_snapshots[metric]
    per_model_pod = agg("max", keys + (["prometheus"] if by_source else []), renamed)
    meta_filters = (*filters, f'engine="{kind}"')
    metadata = (
        select(metadata_record, meta_filters)
        if metadata_record
        else pod_metadata(meta_filters, prefix=prefix)
    )
    return f"({per_model_pod}) * on ({names(engine_pod)}) group_left (serving_config, gpu_type, engine, deployment_mode, backend_uid) ({metadata})"


def native_series(
    metric, filters=(), *, recorded=False, prefix="aibrix", by_source=False
):
    if recorded:
        return select(native_snapshot_name(metric, by_source), filters)
    return native_snapshot(metric, filters, prefix=prefix, by_source=by_source)


native_pod = pool + ["namespace", "pod", "backend_uid"]


def native_counter(
    metric,
    labels,
    win,
    filters=(),
    *,
    recorded=False,
    prefix="aibrix",
    by_source=False,
    per_pod=False,
    metric_filters=(),
):
    series = native_series(
        metric, filters, recorded=recorded, prefix=prefix, by_source=by_source
    )
    if recorded:
        # The canonical snapshot retains data labels as well as its serving scope.
        series = (
            select(native_snapshot_name(metric, by_source), (*filters, *metric_filters))
            + f"[{win}]"
        )
    else:
        if metric_filters:
            # Apply mode filters on the original metric before the metadata join.
            series = native_snapshot(
                metric,
                filters,
                prefix=prefix,
                by_source=by_source,
                metric_filters=metric_filters,
            )
        series = f"({series})[{win}:{stitch_step(win)}]"
    keys = native_pod if per_pod else pool
    return agg(
        "sum", keys + labels + (["prometheus"] if by_source else []), f"rate({series})"
    )


def pd_counter(
    name,
    labels,
    win,
    filters=(),
    *,
    recorded=False,
    prefix="aibrix",
    by_source=False,
    per_pod=False,
):
    def read(metric, extra=()):
        return native_counter(
            metric,
            labels,
            win,
            filters,
            recorded=recorded,
            prefix=prefix,
            by_source=by_source,
            per_pod=True,
            metric_filters=extra,
        )

    metrics = pd_metrics[name]
    vllm = read(metrics[0])
    result = vllm
    if len(metrics) > 1:
        sglang = read(metrics[1])
        if len(metrics) == 3:
            mode = (
                "prefill_compute|prefill_cache"
                if name == "pd_prefill_tokens"
                else "decode"
            )
            realtime = read(metrics[2], (f'mode=~"{mode}"',))
            # Scheduler counters also cover requests that have not completed.
            # Fall back per pod to tokenizer totals on older engines.
            sglang = f"({realtime} or {sglang})"
        result = f"({vllm} or {sglang})"
    keys = (
        (native_pod if per_pod else pool)
        + labels
        + (["prometheus"] if by_source else [])
    )
    return agg("sum", keys, result)


def native_gauge(
    name, filters=(), *, recorded=False, prefix="aibrix", per_pod=False, by_source=False
):
    vllm, sglang = native_state_metrics[name]
    read = lambda metric: native_series(
        metric, filters, recorded=recorded, prefix=prefix, by_source=by_source
    )
    source = ["prometheus"] if by_source else []
    key = native_pod + source
    group = pool + source
    if name != "kv":
        result = f"({agg('sum', key, read(vllm))} or {agg('sum', key, read(sglang))})"
        return result if per_pod else agg("sum", group, result)
    # Weight SGLang independent KV pools by their actual token capacity.
    vllm_usage = agg("avg", key, f"({read(vllm)} >= 0) <= 1")
    usage = f"(({read(sglang)}) >= 0) <= 1"
    capacity = f"({read('sglang:max_total_num_tokens')}) > 0"
    ranks = key + ["engine_rank"]
    weighted = agg("sum", key, f"({usage}) * on ({names(ranks)}) ({capacity})")
    covered = match("and", ranks, capacity, usage)
    complete = f"{agg('count', key, usage)} == {agg('count', key, covered)}"
    fraction = match("and", key, ratio(weighted, agg("sum", key, covered)), complete)
    single = match(
        "and", key, agg("max", key, usage), f"{agg('count', key, usage)} == 1"
    )
    result = f"({vllm_usage} or {fraction} or {single})"
    return result if per_pod else agg("avg", group, result)


def native_source_scope(metrics, filters, win):
    selectors = [
        select(native_snapshot_name(metric) + ":source", filters) for metric in metrics
    ]
    keys = pool + ["observed_prometheus"]
    observed = agg(
        "group",
        keys,
        " or ".join(f"max_over_time({series}[{win}])" for series in selectors),
    )
    active = fresh_reporting(selectors, keys)
    return f"({match('and', keys, observed, active)} or (0 * {observed}))"


def bucketed_throughput(running, tokens, keys):
    # Buckets double in width above four requests. Encode the bounded
    # bucket index once so the expensive Pod-level running query is shared
    # by all seven bucket labels. Require five consecutive 15s snapshots,
    # including the starting boundary of the one-minute token-rate window.
    index = (
        f"clamp_max(clamp_min(ceil(log2(clamp_min(({running}) >= 0, 1))) - 1, 1), 7)"
    )
    bucket = f'count_values by ({names(keys)}) ("bucket_order", {index})'
    stable = f"count_over_time(({bucket})[75s:15s]) == 5"
    for order, (_, _, bound) in enumerate(concurrency_buckets, 1):
        stable = f'label_replace({stable}, "concurrency_bucket", "{bound}", "bucket_order", "^{order}$")'
    return f"({stable}) / 5 * on ({names(keys)}) group_left () ({tokens})"


def curve_sample(filters=(), *, recorded=False, prefix="aibrix", by_source=False):
    running = native_gauge(
        "running",
        filters,
        recorded=recorded,
        prefix=prefix,
        per_pod=True,
        by_source=by_source,
    )
    tokens = pd_counter(
        "pd_decode_tokens",
        [],
        "1m",
        filters,
        recorded=recorded,
        prefix=prefix,
        per_pod=True,
        by_source=by_source,
    )
    return bucketed_throughput(
        running, tokens, native_pod + (["prometheus"] if by_source else [])
    )


dcgm_families = (
    ("DCGM_FI_DEV_GPU_UTIL_RATIO", 1),
    ("DCGM_FI_DEV_GPU_UTIL", 100),
    ("DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO", 1),
    ("DCGM_FI_PROF_GR_ENGINE_ACTIVE", 1),
)


def dcgm_assignments(filters=()):
    selectors = (*scope(filters, cluster), 'UUID!=""', 'namespace!=""', 'pod!=""')
    series = " or ".join(fresh_gauge(name, selectors) for name, _ in dcgm_families)
    return agg("group", cluster + ["UUID", "namespace", "pod"], series)


def dcgm_utilization(filters=(), *, pod_mapping=True):
    device = cluster + ["UUID"]
    keys = device + (
        ["namespace", "pod"] if pod_mapping else ["Hostname", "gpu", "instance"]
    )
    requested = (*scope(filters, cluster), 'UUID!=""')
    parts = []
    exclusive = f"{agg('count', device, dcgm_assignments(filters))} == 1"

    def valid(series, maximum):
        return f"({series} >= 0) <= {maximum}"

    for metric, maximum in dcgm_families:
        mapped = valid(
            select(metric, (*requested, 'namespace!=""', 'pod!=""')), maximum
        )
        if pod_mapping:
            parts.append(f"({agg('max', keys, mapped)} / {maximum})")
        else:
            # Prefer a node/device sample. A pod-mapped process ratio can
            # represent the physical device only with exclusive attribution.
            unassigned = valid(
                select(metric, (*requested, 'namespace=""', 'pod=""')), maximum
            )
            assigned = match("and", device, mapped, exclusive)
            primary = f"topk by ({names(device)}) (1, {agg('max', keys, unassigned)})"
            fallback = f"topk by ({names(device)}) (1, {agg('max', keys, assigned)})"
            parts.append(
                f"(({primary} or on ({names(device)}) {fallback}) / {maximum})"
            )
    union = " or " if pod_mapping else f" or on ({names(device)}) "
    return "(" + union.join(parts) + ")"


def gpu_utilization(filters=(), *, backends=None, prefix="aibrix"):
    region = scope(filters, cluster)
    value = dcgm_utilization(region)
    # A GPU assigned to several pods has no exclusive workload utilization.
    device = cluster + ["UUID"]
    unique_device = f"{agg('count', device, dcgm_assignments(region))} == 1"
    observed = match("and", device, value, unique_device)
    # Likewise do not attribute a shared pod's device to several models.
    ready = backends or ready_backends(region, prefix=prefix)
    counted = gateway_gauge(prefix + "_gateway_backend_gpu_devices", region)
    eligible = match("and", pod_id, f"({ready}) > 0", counted)
    meta = pod_metadata(region, backends=eligible, prefix=prefix)
    pod_key = cluster + ["namespace", "pod"]
    exclusive = match("and", pod_key, meta, f"{agg('count', pod_key, meta)} == 1")
    selected = match(
        "and",
        pool + pod_key,
        exclusive,
        pod_metadata(filters, backends=eligible, prefix=prefix),
    )
    values = (
        f"({observed}) * on ({names(pod_key)}) group_left ({names(dims)}) ({selected})"
    )
    total = agg("sum", pool, values)
    devices = agg("count", pool, values)
    expected = unique_gpu_capacity(filters, backends=ready, prefix=prefix)
    complete = f"({devices}) == on ({names(pool)}) ({expected})"
    return match("and", pool, total, complete), match("and", pool, devices, complete)


def capacity_reporting(filters=(), *, prefix="aibrix"):
    marker = select(prefix + "_gateway_capacity_reporting", filters)
    original = select(prefix + "_gateway_ready_replicas", filters)
    return fresh_reporting([marker, original], cluster)


def capacity_window_reporting(
    filters, win, *, prefix="aibrix", labels=None, recorded=None
):
    labels = labels or cluster
    requested = scope(filters, cluster)
    if recorded is None:
        candidates = [
            select(prefix + "_gateway_capacity_reporting", requested),
            select(prefix + "_gateway_ready_replicas", requested),
        ]
        current = fresh_reporting(candidates, labels)
        baseline = fresh_reporting(candidates, labels, " offset " + win)
        coverage = f"count_over_time(({current})[{win}:30s]) >= ({win} / 30s)"
    else:
        current = fresh_reporting([recorded], labels)
        baseline = fresh_reporting([recorded], labels, " offset " + win)
        coverage = f"count_over_time({recorded}[{win}]) >= ({win} / 30s)"
    return match("and", labels, match("and", labels, current, baseline), coverage)


def average_capacity(ready, reporting, win):
    ready = agg("max", pool, ready)
    reporting = agg("group", cluster, reporting)
    return f"sum_over_time(({ready})[{win}:30s]) / on ({names(cluster)}) group_left () (count_over_time(({reporting})[{win}:30s]))"


def average_gpu_capacity(devices, ready, reporting, win):
    missing = match("unless", pool, ready, devices)
    incomplete = f"count_over_time(({missing})[{win}:30s]) > 0"
    return match("unless", pool, average_capacity(devices, reporting, win), incomplete)


def generate_rules():
    start = """apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: aibrix-phase0-performance-rules
  namespace: aibrix-system
  labels:
    release: prometheus
    app.kubernetes.io/part-of: aibrix
spec:"""
    lines = [
        "# Phase 0 rollups, computed from one scrape stream per gateway.",
        "# Preserve cluster and serving labels, and preserve le on all bucket records.",
        start.rstrip(),
        "  groups:",
    ]

    def group(name, interval):
        lines.extend(
            (
                "",
                f"  - name: aibrix.phase0.{name}",
                f"    interval: {interval}",
                "    rules:",
            )
        )

    def put(name, expression):
        if not name.startswith("aibrix:"):
            name = "aibrix:" + name
        lines.append("    - record: " + name)
        if len(expression) < 104:
            lines.append("      expr: " + expression)
        else:
            lines.append("      expr: |")
            lines.extend(
                "        " + row
                for row in wrap(
                    expression,
                    width=112,
                    break_long_words=False,
                    break_on_hyphens=False,
                )
            )

    def local_record(name, filters=()):
        # Prometheus attaches external labels on remote write. Do not reuse
        # other installations' retained rollups as local rule intermediates.
        return select(
            name,
            (
                *filters,
                *(f'{label}=""' for label in prometheus_source + ["__tenant_id__"]),
            ),
        )

    group("capacity", "30s")
    backend_record = "aibrix:gateway_backend_ready:unique"
    put(backend_record, ready_backends())
    put("gateway_ready_replicas:max", ready_capacity(backends=backend_record))
    put(
        "gateway_ready_replicas_total:max",
        agg("sum", pool[:-1], local_record("aibrix:gateway_ready_replicas:max")),
    )
    put("gateway_capacity_reporting:present", capacity_reporting())
    reporter_sources = "aibrix:gateway_telemetry_scrape:capacity_reporting"
    put(
        reporter_sources,
        fresh_reporting(
            ["aibrix_gateway_capacity_reporting", "aibrix_gateway_ready_replicas"],
            cluster + ["prometheus"],
        ),
    )
    # Preserve the named raw installations observed by a cluster-wide rule
    # evaluator. This lets a recorded-only query detect a partial evaluation
    # even after raw Pod identities have expired.
    capacity_sources = ('prometheus!=""',)
    observations = [
        agg("group", pool + ["prometheus"], fresh_gauge(metric, capacity_sources))
        for metric in ("aibrix_gateway_backend_ready", "aibrix_gateway_ready_replicas")
    ]
    observed_capacity = f"({' or '.join(observations)})"
    put(
        "gateway_capacity_source:present",
        agg(
            "group",
            pool + ["observed_prometheus"],
            f'label_replace({observed_capacity}, "observed_prometheus", "$1", "prometheus", "(.+)")',
        ),
    )
    put("gateway_ready_gpu_devices:sum", unique_gpu_capacity(backends=backend_record))
    gpu_sum, gpu_count = gpu_utilization(backends=backend_record)
    put("gateway_gpu_utilization:sum", gpu_sum)
    put("gateway_gpu_utilization:count", gpu_count)

    group("canonical_counters", "15s")
    current = "aibrix:gateway_telemetry_scrape:current"
    put(current, current_gateway_choice())
    metrics = dict(records.values())
    for stem in tail_metrics:
        metrics[tail_name(stem) + "_bucket"] = dims + ["le"]
    for stem in ("ttft_ms", "tpot_ms"):
        metrics[stem + "_sum"] = histograms[stem]
        metrics[stem + "_count"] = histograms[stem]
    metrics["paired_tpot_ms_total"] = dims + ["source"]
    metrics["paired_tpot_relative_error_sum"] = dims
    metrics["paired_tpot_relative_error_count"] = dims
    for metric, labels in metrics.items():
        put(canonical_name(metric), canonical_counter(metric, labels, choice=current))

    native_meta = "aibrix:engine_telemetry_scrape:pod_metadata"
    put(native_meta, pod_metadata())
    curve_metrics = native_state_metrics["running"] + pd_metrics["pd_decode_tokens"]
    for metric in native_snapshots:
        put(
            native_snapshot_name(metric),
            native_snapshot(metric, metadata_record=native_meta),
        )
        if metric in curve_metrics:
            put(
                native_snapshot_name(metric, True),
                native_snapshot(metric, by_source=True, metadata_record=native_meta),
            )
        put(
            native_snapshot_name(metric) + ":source",
            source_scope(
                native_snapshot(metric, by_source=True, metadata_record=native_meta),
                dims,
            ),
        )

    native_curve = "aibrix:engine_counter_concurrency_throughput"
    curve_keys = pool + ["concurrency_bucket"]
    sample = curve_sample(recorded=True)
    put(native_curve + ":sum", agg("sum", curve_keys, sample))
    put(native_curve + ":count", agg("count", curve_keys, sample))
    put(
        native_curve + ":source",
        source_scope(
            curve_sample(recorded=True, by_source=True), dims + ["concurrency_bucket"]
        ),
    )

    for state in native_state_metrics:
        values = native_gauge(state, recorded=True, per_pod=True)
        put("aibrix:engine_counter_state_" + state + ":sum", agg("sum", pool, values))
        if state == "kv":
            put(
                "aibrix:engine_counter_state_" + state + ":count",
                agg("count", pool, values),
            )

    for win in windows:
        group("rollups_" + win, "30s" if win in ("1m", "5m") else "5m")
        capacity = local_record("aibrix:gateway_ready_replicas:max")
        reporting = local_record("aibrix:gateway_capacity_reporting:present")
        device_capacity = local_record("aibrix:gateway_ready_gpu_devices:sum")
        put(
            "gateway_capacity_reporting:present" + win,
            f"max_over_time({reporting}[{win}])",
        )
        source = local_record("aibrix:gateway_capacity_source:present")
        observed = f"max_over_time({source}[{win}])"
        reported = capacity_window_reporting(
            (), win, labels=cluster + ["prometheus"], recorded=reporter_sources
        )
        covered = f'label_replace({reported}, "observed_prometheus", "$1", "prometheus", "(.+)")'
        put(
            "gateway_capacity_source:present" + win,
            f"({match('and', cluster + ['observed_prometheus'], observed, covered)} or (0 * {observed}))",
        )
        full_window = capacity_window_reporting((), win, recorded=reporting)
        put(
            "gateway_ready_replicas:avg" + win,
            match(
                "and", cluster, average_capacity(capacity, reporting, win), full_window
            ),
        )
        put(
            "gateway_ready_gpu_devices:avg" + win,
            match(
                "and",
                cluster,
                average_gpu_capacity(device_capacity, capacity, reporting, win),
                full_window,
            ),
        )
        for part in ("sum", "count"):
            metric = local_record("aibrix:gateway_gpu_utilization:" + part)
            put(
                "gateway_gpu_utilization:" + part + win,
                match("and", cluster, f"sum_over_time({metric}[{win}])", full_window),
            )
        chosen = "aibrix:gateway_telemetry_scrape:window" + win
        put(chosen, gateway_choice(win))
        handoff = "aibrix:gateway_telemetry_scrape:handoff" + win
        put(handoff, gateway_handoff(win, choice=chosen))

        def observed(
            metric,
            labels,
            filters=(),
            win=win,
            chosen=chosen,
            handoff=handoff,
            *,
            per_target=False,
        ):
            return counter(
                metric,
                labels,
                win,
                filters,
                choice=chosen,
                handoff=handoff,
                per_target=per_target,
            )

        put(
            f"perf_routed_output_tokens:incomplete{win}",
            incomplete_routed_output((), win, choice=chosen),
        )
        for name, (metric, labels) in records.items():
            if (
                not name.endswith("_bucket")
                or name.removesuffix("_bucket") not in tail_metrics
            ):
                put(rec(name, win), observed(metric, labels))
                put(source_name(name, win), counter_scope(metric, labels, win, chosen))
                if name == "requests_completed_by_route":
                    # Keep the original family available to consumers that
                    # only know the pre-route aggregate. Route-aware panels
                    # read the separate family and can detect old recordings.
                    put(
                        rec("requests_completed", win),
                        agg(
                            "sum", cluster + complete[:-1], local_record(rec(name, win))
                        ),
                    )
                continue
            stem = name.removesuffix("_bucket")
            # Each stored bucket family uses a single set of bounds. Keep
            # the original family at the legacy bounds for arbitrary joins.
            common = compatible_base_buckets(
                lambda *f, metric=metric, labels=labels, observed=observed: observed(
                    metric, labels, f, per_target=True
                ),
                lambda *f, stem=stem, labels=labels, observed=observed: observed(
                    tail_name(stem) + "_bucket", labels, f, per_target=True
                ),
                endpoint + [label for label in labels if label != "le"],
            )
            put(rec(name, win), agg("sum", cluster + labels, common))
            put(
                compatible_name(stem, "extended", win),
                agg(
                    "sum",
                    cluster + labels,
                    coherent_extended(
                        lambda *f, metric=metric, labels=labels, observed=observed: (
                            observed(metric, labels, f, per_target=True)
                        ),
                        lambda *f, stem=stem, labels=labels, observed=observed: (
                            observed(
                                tail_name(stem) + "_bucket", labels, f, per_target=True
                            )
                        ),
                        endpoint + [label for label in labels if label != "le"],
                    ),
                ),
            )
            coverage = counter_scope(metric, labels, win, chosen)
            extended_coverage = counter_scope(
                tail_name(stem) + "_bucket", labels, win, chosen
            )
            put(source_name(name, win), f"({coverage} or {extended_coverage})")

        for name, metrics in pd_metrics.items():
            role = (
                "prefill"
                if "prefill" in name
                else ("decode" if "decode" in name else "prefill|decode")
            )
            filters = (f'deployment_mode=~"{role}"',)
            labels = ["le"] if name.endswith("_bucket") else []
            put(rec(name, win), pd_counter(name, labels, win, filters, recorded=True))
            put(source_name(name, win), native_source_scope(metrics, filters, win))
        curve_sources = f"max_over_time({native_curve}:source[{win}])"
        active_sources = native_source_scope(curve_metrics, (), win)
        curve_scope = f"({curve_sources}) * on ({names(pool + ['observed_prometheus'])}) group_left () ({active_sources})"
        for part in ("sum", "count"):
            put(
                f"perf_concurrency_engine_throughput_{part}:avg{win}",
                f"sum_over_time({native_curve}:{part}[{win}])",
            )
            put(source_name(f"concurrency_engine_throughput_{part}", win), curve_scope)
        for state, metrics in native_state_metrics.items():
            metric = "aibrix:engine_counter_state_" + state
            if state == "kv":
                for part in ("sum", "count"):
                    put(
                        f"perf_engine_{state}_{part}:avg{win}",
                        f"sum_over_time({metric}:{part}[{win}])",
                    )
                    put(
                        source_name(f"engine_{state}_{part}", win),
                        native_source_scope(metrics, (), win),
                    )
            else:
                put(
                    f"perf_engine_{state}:avg{win}",
                    f"avg_over_time({metric}:sum[{win}])",
                )
                put(
                    source_name(f"engine_{state}", win),
                    native_source_scope(metrics, (), win),
                )

        def read(metric, labels=pool, *filters, win=win):
            return agg("sum", labels, local_record(rec(metric, win), filters))

        all_input = read("tokens", pool, 'token_type="input"')
        covered = read("tokens", pool, 'token_type="input_with_cache_metrics"')
        hit = read("tokens", pool, 'token_type="cached_input"')
        put("perf_prefix_cache_hit_ratio:" + win, ratio(hit, covered, zero=True))
        put(
            "perf_prefix_cache_reporting_coverage_ratio:" + win,
            ratio(covered, all_input, zero=True),
        )
        for token_type in ("input", "output"):
            filter_token = f'token_type="{token_type}"'
            put(
                f"perf_mean_{token_type}_tokens:{win}",
                ratio(
                    read("token_usage_sum", pool, filter_token),
                    read("token_usage_count", pool, filter_token),
                ),
            )

        for stem, labels in histograms.items():
            quantiles = (0, 50, 90, 95, 99, 100)
            buckets = rec(stem + "_bucket", win)
            if stem in tail_metrics:
                extended = compatible_name(stem, "extended", win)
                buckets = normal_bucket(
                    stem,
                    lambda *f, name=buckets: local_record(name, f),
                    lambda *f, name=extended: local_record(name, f),
                )
            else:
                buckets = local_record(buckets)
            for q in quantiles:
                name = {0: "min_bucket_estimate", 100: "max_bucket_estimate"}.get(
                    q, f"p{q}"
                )
                put(
                    f"perf_{stem}:{name}_{win}",
                    f"histogram_quantile({q / 100:g}, {buckets})",
                )
            base = "token_usage" if stem == "request_usage_tokens" else stem
            totals = agg("sum", cluster + labels, local_record(rec(base + "_sum", win)))
            count = agg(
                "sum", cluster + labels, local_record(rec(base + "_count", win))
            )
            put(f"perf_{stem}:mean{win}", ratio(totals, count))
            seconds = {"1m": 60, "5m": 300, "1h": 3600, "1d": 86400}[win]
            put(f"perf_{stem}:observations{win}", f"{seconds} * {count}")
        for metric in ("ttft", "tpot"):
            stem = "concurrency_" + metric
            put(
                f"perf_{stem}_ms:mean{win}",
                ratio(
                    local_record(rec(stem + "_ms_sum", win)),
                    local_record(rec(stem + "_count", win)),
                ),
            )
        estimate = "1000 * " + ratio(
            local_record(rec("concurrency_running_sum", win)),
            local_record(rec("concurrency_tpot_ms_sum", win)),
        )
        put(f"perf_concurrency_inflight_throughput_estimate:mean{win}", estimate)

        if win == "5m":
            observation_key = cluster + field[:-1]
            observed_fields = read(
                "field_observation", observation_key, 'status="observed"'
            )
            eligible_fields = read(
                "field_observation", observation_key, 'status!="ineligible"'
            )
            put(
                "perf_field_observation_coverage_ratio:5m",
                ratio(observed_fields, eligible_fields, zero=True),
            )

        def paired(source, observed=observed):
            return agg(
                "sum",
                pool,
                observed(
                    "paired_tpot_ms_total", dims + ["source"], (f'source="{source}"',)
                ),
            )

        put(
            "perf_paired_tpot_ratio:" + win,
            ratio(paired("gateway_observed"), paired("engine_native")),
        )
        sample_count = observed("paired_tpot_relative_error_count", dims)
        put(
            "perf_paired_tpot_mape:" + win,
            ratio(observed("paired_tpot_relative_error_sum", dims), sample_count),
        )
        put("perf_paired_tpot_samples:rate" + win, sample_count)
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Generate Phase 0 Prometheus recording rules"
    )
    parser.add_argument(
        "--check", action="store_true", help="Verify the checked-in manifest"
    )
    args = parser.parse_args()
    destination = (
        Path(__file__).resolve().parents[1] / "monitor/prometheus_rules_phase0.yaml"
    )
    generated = generate_rules()
    if args.check:
        if destination.read_text() != generated:
            raise SystemExit(
                f"{destination} differs from the generated recording rules"
            )
    else:
        destination.write_text(generated)
