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
import json
import re
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
dashboard = (
    ROOT / "observability/grafana/AIBrix_Phase0_Performance_Baseline_Dashboard.json"
)
d = json.loads(dashboard.read_text())
p = {panel["id"]: panel for panel in d["panels"]}
kw = re.compile(r"\$\{([A-Za-z_]\w*)(?::raw)?\}|\$([A-Za-z_]\w*)")


def interpolate(expr, options=None):
    values = {
        key: ".*"
        for key in (
            "cluster",
            "region",
            "vdc",
            "model",
            "serving_config",
            "gpu_type",
            "engine",
            "deployment_mode",
            "source",
            "history",
        )
    }
    values.update(window="5m", history="aibrix", __range="1h")
    values.update(options or {})
    values.setdefault(
        "phase0_step", "15s" if values["window"] in ("1m", "5m") else "1m"
    )
    return kw.sub(lambda m: values[m[1] or m[2]], expr)


def query(i, ref="A", **options):
    return interpolate(
        next(t["expr"] for t in p[i]["targets"] if t["refId"] == ref), options
    )


def sample_text(metric="", **labels):
    return (
        metric
        + "{"
        + ",".join(f"{k}={json.dumps(v)}" for k, v in sorted(labels.items()))
        + "}"
    )


def stream(metric, value, **labels):
    return {"series": sample_text(metric, **labels), "values": value}


def rexpr(expr, v=None, at="10m", **labels):
    return {
        "expr": expr if v is None else f"round({expr}, 0.0001)",
        "eval_time": at,
        "exp_samples": []
        if v is None
        else [{"labels": sample_text(**labels), "value": v}],
    }


def many(expr, samples, at="10m"):
    return {
        "expr": f"round({expr}, 0.0001)",
        "eval_time": at,
        "exp_samples": [{"labels": sample_text(**l), "value": v} for l, v in samples],
    }


def test(name, inputs, checks):
    return {
        "name": name,
        "interval": "15s",
        "input_series": inputs,
        "promql_expr_test": checks,
    }


def dims(
    cluster="east",
    model="q",
    serving_config="d",
    gpu_type="H100",
    engine="vllm",
    deployment_mode="disaggregated",
):
    return {
        "cluster": cluster,
        "model": model,
        "serving_config": serving_config,
        "gpu_type": gpu_type,
        "engine": engine,
        "deployment_mode": deployment_mode,
    }


def reporting(
    instance,
    cluster="east",
    job="monitor",
    *,
    phase0=True,
    preferred=False,
    ticks="1+0x48",
):
    metric = (
        "aibrix_gateway_capacity_reporting"
        if phase0
        else "aibrix_perf_requests_arrived_total"
    )
    priority = {"aibrix_phase0_scrape": "primary"} if preferred else {}
    return stream(
        metric, ticks, instance=instance, cluster=cluster, job=job, **priority
    )


def state(key, value, instance, **attrs):
    return stream(
        "aibrix_gateway_backend_ready",
        value,
        instance=instance,
        backend_namespace="models",
        backend_pod=key,
        backend_uid=key,
        **attrs,
    )


def completed(delta, instance, job, attrs, status="success", *, series=None):
    return stream(
        "aibrix_perf_requests_completed_total",
        series if series is not None else f"0+{delta}x48",
        instance=instance,
        job=job,
        lora_adapter="",
        status=status,
        route_state="unrouted" if status == "rejected" else "routed",
        **attrs,
    )


def constant(n):
    return f"{n}+0x48"


east = dims()
west = dims(cluster="west")
primary = {"aibrix_phase0_scrape": "primary"}
pd = "disaggregated|prefill|decode|encode"
backend = [
    state("d1", constant(1), "gwA", **dict(east, deployment_mode="decode")),
    state("d1", constant(0), "gwB", **dict(east, deployment_mode="decode")),
    state("d2", constant(0), "gwA", **dict(east, deployment_mode="decode")),
    state("d2", constant(1), "gwB", **dict(east, deployment_mode="decode")),
    state("d1", constant(1), "gwA", **dict(west, deployment_mode="decode")),
    state(
        "p1",
        constant(1),
        "gwA",
        **dict(east, deployment_mode="prefill", gpu_type="L4", serving_config="p"),
    ),
    state("p2", constant(1), "gwA", **dict(east, deployment_mode="prefill")),
    state("agg1", constant(1), "gwA", **dict(east, deployment_mode="aggregated")),
]
counts = [
    completed(75, "gwA", "annotations", east),
    completed(75, "gwA", "monitor", dict(east, **primary)),
    completed(30, "gwA", "monitor", west),
    completed(
        15,
        "gwA",
        "monitor",
        dict(
            east,
            serving_config="unattributed",
            gpu_type="unknown",
            engine="unknown",
            deployment_mode="aggregated",
            **primary,
        ),
        "rejected",
    ),
    completed(
        45, "gwA", "monitor", dict(east, deployment_mode="aggregated", **primary)
    ),
]
ready = [
    (dict(east, deployment_mode="decode"), 2),
    (dict(west, deployment_mode="decode"), 1),
    (dict(east, deployment_mode="prefill", gpu_type="L4", serving_config="p"), 1),
    (dict(east, deployment_mode="prefill"), 1),
]
cases = [
    test(
        "duplicate scrapes, local blacklists, heterogeneous PD, and clusters",
        backend
        + counts
        + [
            reporting("gwA", "east", preferred=True),
            reporting("gwA", "east", "annotations"),
            reporting("gwA", "west"),
        ],
        [
            many(query(3, deployment_mode=pd), ready),
            many(query(4, deployment_mode=pd), [(east, 2.5), (west, 2)]),
            rexpr(
                query(25, "B", deployment_mode=pd, gpu_type="H100", cluster="east"),
                1,
                model="q",
                cluster="east",
                status="rejected",
            ),
            many(
                query(2, "B", gpu_type="L4"),
                [
                    ({"cluster": "east", "model": "q", "status": "success"}, 8),
                    ({"cluster": "east", "model": "q", "status": "rejected"}, 1),
                    ({"cluster": "west", "model": "q", "status": "success"}, 2),
                ],
            ),
        ],
    ),
    test(
        "capacity averaged over the rate window during scale-out",
        [
            state("d1", constant(1), "gwA", **dict(east, deployment_mode="decode")),
            state("d2", "0+0x31 1+0x16", "gwA", **dict(east, deployment_mode="decode")),
            completed(90, "gwA", "monitor", east),
            reporting("gwA"),
        ],
        [rexpr(query(4, deployment_mode=pd), 4, **east)],
    ),
]
partial = dict(east, model="partial", deployment_mode="aggregated")
cases.append(
    test(
        "partial usage, missing coverage numerator, and first sink drop",
        [
            stream(
                "aibrix_perf_tokens_total",
                "0+150x48",
                instance="gwA",
                lora_adapter="",
                token_type="input",
                **partial,
            ),
            stream(
                "aibrix_perf_request_usage_tokens_count",
                "0+15x48",
                instance="gwA",
                lora_adapter="",
                token_type="input",
                **partial,
            ),
            stream(
                "aibrix_perf_request_usage_tokens_sum",
                "0+150x48",
                instance="gwA",
                lora_adapter="",
                token_type="input",
                **partial,
            ),
            reporting("gwA", job=""),
            completed(60, "gwA", "", partial),
            stream(
                "aibrix_perf_field_observation_total",
                "0+5x48",
                instance="gwA",
                model="partial",
                cluster="east",
                field="ttft",
                source="engine_native",
                status="missing",
            ),
            stream(
                "aibrix_perf_collector_dropped_records_total",
                "0+0x38 1+0x9",
                instance="gwA",
                cluster="east",
                reason="write_error",
            ),
        ],
        [
            rexpr(
                query(20, model="partial"),
                10,
                cluster="east",
                model="partial",
                serving_config="d",
            ),
            rexpr(query(20, "B", model="partial")),
            rexpr(
                query(22, model="partial"),
                0,
                cluster="east",
                model="partial",
                serving_config="d",
            ),
            rexpr(
                query(27, model="partial"),
                0,
                cluster="east",
                model="partial",
                field="ttft",
                source="engine_native",
            ),
            rexpr(query(28) + " > bool 0", 1, cluster="east", reason="write_error"),
        ],
    )
)
paired = [
    stream(
        "aibrix_perf_paired_tpot_ms_total",
        "0+15x48",
        instance="gwA",
        source="gateway_observed",
        **east,
    ),
    stream(
        "aibrix_perf_paired_tpot_ms_total",
        "0+10x48",
        instance="gwA",
        source="engine_native",
        **east,
    ),
    stream(
        "aibrix_perf_paired_tpot_relative_error_sum", "0+0.5x48", instance="gwA", **east
    ),
    stream(
        "aibrix_perf_paired_tpot_relative_error_count", "0+1x48", instance="gwA", **east
    ),
    stream(
        "aibrix_perf_tpot_ms_sum",
        "0+1000x48",
        instance="gwA",
        source="engine_native",
        **east,
    ),
]
cases.append(
    test(
        "paired ratio and MAPE are independent of unpaired latency",
        paired + [reporting("gwA", job="")],
        [rexpr(query(14), 1.5, **east), rexpr(query(30), 0.5, **east)],
    )
)
retained = [
    stream(
        "aibrix:perf_engine_queue_wait_ms_bucket:rate1d", constant(value), le=le, **east
    )
    for le, value in [("10", 1), ("20", 2), ("+Inf", 2)]
]
scalar = dict(west, source="engine_native")
retained.append(stream("aibrix:perf_ttft_ms:p95_1d", constant(19), **scalar))
cases.append(
    test(
        "only retained buckets or exact per-tuple percentiles",
        retained,
        [
            rexpr(query(8, "B", window="1d", history="aibrix_no_raw"), 19, **east),
            rexpr(query(11, "B", window="1d", history="aibrix_no_raw"), 19, **scalar),
        ],
    )
)
optional = [
    stream(
        "DCGM_FI_DEV_GPU_UTIL",
        constant(35),
        cluster="east",
        instance="nodeA:9400",
        Hostname="nodeA",
        gpu="0",
        UUID="GPU-a",
    ),
    stream(
        "DCGM_FI_PROF_GR_ENGINE_ACTIVE",
        constant(0.7),
        cluster="east",
        instance="nodeB:9400",
        Hostname="nodeB",
        gpu="0",
        UUID="GPU-b",
    ),
    stream(
        "vllm:num_requests_running",
        constant(7),
        cluster="east",
        instance="decode:8000",
        model_name="q",
    ),
    stream(
        "vllm:generation_tokens_total",
        "0+150x48",
        cluster="east",
        instance="decode:8000",
        model_name="q",
    ),
    stream(
        "gateway_prefill_time_bucket_total",
        "0+30x48",
        cluster="east",
        instance="gwA",
        model="q",
        bucket="50-100ms",
    ),
]
for metric in (
    "vllm:request_time_per_output_token_seconds_bucket",
    "vllm:inter_token_latency_seconds_bucket",
):
    for le, increment in (("0.01", 15), ("0.02", 30), ("+Inf", 30)):
        optional.append(
            stream(
                metric,
                f"0+{increment}x48",
                cluster="east",
                instance="decode:8000",
                model_name="q",
                le=le,
            )
        )
cases.append(
    test(
        "GPU identity and profiling fallback, vLLM raw TPOT and decode, P/D prefill",
        optional,
        [
            many(
                query(23, "B"),
                [
                    (
                        {
                            "cluster": "east",
                            "instance": "nodeA:9400",
                            "Hostname": "nodeA",
                            "gpu": "0",
                            "UUID": "GPU-a",
                        },
                        0.35,
                    ),
                    (
                        {
                            "cluster": "east",
                            "instance": "nodeB:9400",
                            "Hostname": "nodeB",
                            "gpu": "0",
                            "UUID": "GPU-b",
                        },
                        0.7,
                    ),
                ],
            ),
            rexpr(query(29, "A"), 19, cluster="east", model_name="q"),
            rexpr(query(29, "B"), 19, cluster="east", model_name="q"),
            rexpr(query(31), 2, cluster="east", model="q", bucket="50-100ms"),
            rexpr(
                query(18),
                10,
                cluster="east",
                model="q",
                serving_config="unattributed",
                gpu_type="unknown",
                engine="vllm",
                deployment_mode="unknown",
                concurrency_bucket="5-8",
                bucket_order="2",
                replica_load="2 / 5-8 / east /  /  / q / unattributed / unknown / vllm / unknown",
            ),
        ],
    )
)
cases.append(
    test(
        "all dashboard queries parse with actual Grafana substitutions",
        [],
        [
            (
                rexpr("count_over_time(" + interpolate(target["expr"]) + ")", 24)
                if panel["id"] == 32
                else rexpr(interpolate(target["expr"]))
            )
            for panel in d["panels"]
            for target in panel.get("targets", [])
        ],
    )
)


# Exercise the boundary cases found by the independent review, against the
# actual dashboard expressions and again with the packaged rules loaded.
def duration_buckets(stem, gateway, bounds, **labels):
    return [
        stream(
            stem + "_bucket",
            f"0+{amount}x48",
            le=le,
            instance=gateway,
            job="monitor",
            **labels,
        )
        for le, amount in bounds
    ]


def lookback_checks():
    selected = query(32, "A", history="aibrix_no_raw")
    heatmap = test(
        "heatmap cardinality, hourly alignment and missing data in an absolute range",
        [
            stream(
                "aibrix:perf_requests_arrived:rate1h",
                "0+0x239 9+0x239 0+0x120",
                cluster="east",
                model="q",
            )
        ],
        [
            rexpr(f"count_over_time({selected})", 24, at="2h17m"),
            rexpr(f"last_over_time({selected})", 0, at="2h17m"),
            rexpr(f"last_over_time({selected})", 9, at="1h59m59s"),
            rexpr(
                f"last_over_time({query(32, 'G', history='aibrix_no_raw')}) != bool last_over_time({query(32, 'G', history='aibrix_no_raw')})",
                1,
                at="2h17m",
            ),
        ],
    )
    discovery_query = (
        interpolate(
            next(
                v["definition"] for v in d["templating"]["list"] if v["name"] == "model"
            )
        )
        .removeprefix("query_result(")
        .removesuffix(")")
    )
    discover_models = test(
        "model discovery joins vLLM-only models and rollups with identical metric labels",
        [
            *[
                stream(
                    metric,
                    constant(4),
                    cluster="east",
                    model_name="native-only",
                    instance="vllm:8000",
                    engine="0",
                )
                for metric in (
                    "vllm:request_time_per_output_token_seconds_count",
                    "vllm:num_requests_running",
                    "vllm:kv_cache_usage_perc",
                )
            ],
            *[
                stream(
                    "aibrix:perf_requests_arrived:rate" + window,
                    constant(4),
                    cluster="east",
                    model="archived",
                )
                for window in ("5m", "1d")
            ],
        ],
        [
            many(
                discovery_query,
                [({"model": "native-only"}, 1), ({"model": "archived"}, 1)],
            )
        ],
    )
    concurrency = test(
        "archived Graph 4 supports both the day window and old estimate names",
        [
            stream(
                "aibrix:perf_concurrency_ttft_ms:mean1d",
                constant(21),
                source="engine_native",
                concurrency_bucket="5-8",
                **east,
            ),
            stream(
                "aibrix:perf_concurrency_ttft_ms:mean1d",
                constant(42),
                source="engine_native",
                concurrency_bucket="5-8",
                **dict(east, gpu_type="L4"),
            ),
            stream(
                "aibrix:perf_concurrency_decode_throughput_tok_per_s:mean5m",
                constant(18),
                source="engine_native",
                concurrency_bucket="5-8",
                **east,
            ),
        ],
        [
            many(
                query(16, window="1d", history="aibrix_no_raw"),
                [
                    (
                        dict(
                            east,
                            source="engine_native",
                            concurrency_bucket="5-8",
                            bucket_order="2",
                            replica_load="2 / 5-8 / east /  /  / q / d / H100 / vllm / disaggregated / engine_native",
                        ),
                        21,
                    ),
                    (
                        dict(
                            east,
                            gpu_type="L4",
                            source="engine_native",
                            concurrency_bucket="5-8",
                            bucket_order="2",
                            replica_load="2 / 5-8 / east /  /  / q / d / L4 / vllm / disaggregated / engine_native",
                        ),
                        42,
                    ),
                ],
            ),
            rexpr(
                query(33, window="5m", history="aibrix_no_raw"),
                18,
                **dict(
                    east,
                    source="engine_native",
                    concurrency_bucket="5-8",
                    bucket_order="2",
                    replica_load="2 / 5-8 / east /  /  / q / d / H100 / vllm / disaggregated / engine_native",
                ),
            ),
        ],
    )
    return [heatmap, discover_models, concurrency]


def rollout_and_capacity_checks():
    pool = dict(east, serving_config="unattributed", deployment_mode="aggregated")
    known = dict(pool, serving_config="cfg")
    routed = test(
        "an unknown config does not make a request unrouted",
        [
            reporting("gw"),
            state("d1", constant(1), "gw", **pool),
            completed(30, "gw", "monitor", pool),
            completed(15, "gw", "monitor", dict(pool, gpu_type="L4"), "error"),
            completed(15, "gw", "monitor", dict(pool, gpu_type="unknown"), "rejected"),
        ],
        [
            rexpr(query(4, gpu_type="H100"), 2, **pool),
            rexpr(query(25, "A", gpu_type="H100")),
            rexpr(
                query(25, "B", gpu_type="H100"),
                1,
                cluster="east",
                model="q",
                status="rejected",
            ),
        ],
    )
    disagreement = test(
        "a Pod reported under two hardware labels belongs to one pool",
        [
            reporting("gwA"),
            reporting("gwB"),
            state("a", constant(0), "gwA", **known),
            state("a", constant(1), "gwB", **dict(known, gpu_type="unknown")),
        ],
        [
            rexpr("sum(" + query(3) + ")", 1),
            rexpr(query(3, gpu_type="H100"), 1, **known),
            rexpr(query(3, gpu_type="unknown")),
        ],
    )
    mixed = test(
        "a partial upgrade retains the largest legacy capacity as a lower bound",
        [
            reporting("gw-new"),
            reporting("gw-old", phase0=False),
            state("a", constant(1), "gw-new", **known),
            stream(
                "aibrix_gateway_ready_replicas",
                constant(3),
                instance="gw-old",
                job="monitor",
                **known,
            ),
        ],
        [rexpr(query(3), 3, **known)],
    )
    shutdown = test(
        "a gateway continues reporting after every backend is deleted",
        [
            reporting("gw"),
            state("d1", "1+0x31 stale", "gw", **known),
            state("d2", "1+0x31 stale", "gw", **known),
            stream(
                "aibrix_perf_requests_completed_total",
                "0+57x31 1767+0x16",
                instance="gw",
                job="monitor",
                lora_adapter="",
                route_state="routed",
                status="success",
                **known,
            ),
        ],
        [rexpr(query(4), 2, **known)],
    )
    usage = test(
        "a legacy exporter cannot inflate the observed mean token usage",
        [
            reporting("new"),
            reporting("old", phase0=False),
            stream(
                "aibrix_perf_request_usage_tokens_sum",
                "0+150x48",
                instance="new",
                job="monitor",
                token_type="input",
                **known,
            ),
            stream(
                "aibrix_perf_request_usage_tokens_count",
                "0+15x48",
                instance="new",
                job="monitor",
                token_type="input",
                **known,
            ),
            stream(
                "aibrix_perf_tokens_total",
                "0+150x48",
                instance="old",
                job="monitor",
                token_type="input",
                **known,
            ),
            stream(
                "aibrix_perf_tokens_total",
                "0+150x48",
                instance="new",
                job="monitor",
                token_type="input",
                **known,
            ),
        ],
        [rexpr(query(20), 10, cluster="east", model="q", serving_config="cfg")],
    )
    tail = test(
        "mixed Prometheus bucket spellings add legacy observations only once",
        [
            reporting("new-text"),
            reporting("new-canonical"),
            reporting("old", phase0=False),
            *duration_buckets(
                "aibrix_perf_gateway_e2e_ms",
                "old",
                (("60000", 0), ("150000", 80), ("+Inf", 80)),
                **known,
            ),
            *duration_buckets(
                "aibrix_perf_gateway_e2e_ms",
                "new-text",
                (("60000", 0), ("150000", 0), ("+Inf", 10)),
                **known,
            ),
            *duration_buckets(
                "aibrix_perf_gateway_e2e_extended_ms",
                "new-text",
                (("150000", 0), ("300000", 10), ("600000", 10), ("+Inf", 10)),
                **known,
            ),
            *duration_buckets(
                "aibrix_perf_gateway_e2e_ms",
                "new-canonical",
                (("60000.0", 0), ("150000.0", 0), ("+Inf", 10)),
                **known,
            ),
            *duration_buckets(
                "aibrix_perf_gateway_e2e_extended_ms",
                "new-canonical",
                (("150000.0", 0), ("300000.0", 10), ("600000.0", 10), ("+Inf", 10)),
                **known,
            ),
        ],
        [
            rexpr(query(9, "B"), 262500, **known),
            rexpr(
                'absent(aibrix:perf_gateway_e2e_ms_bucket:rate5m{le=~"(300000|600000)([.]0+)?"})',
                1,
            ),
        ],
    )
    tail_overflow = test(
        "legacy overflow keeps the mixed fleet on the common histogram bounds",
        [
            reporting("new"),
            reporting("old", phase0=False),
            *duration_buckets(
                "aibrix_perf_gateway_e2e_ms",
                "old",
                (("60000.0", 0), ("150000.0", 60), ("+Inf", 80)),
                **known,
            ),
            *duration_buckets(
                "aibrix_perf_gateway_e2e_ms",
                "new",
                (("60000.0", 0), ("150000.0", 0), ("+Inf", 20)),
                **known,
            ),
            *duration_buckets(
                "aibrix_perf_gateway_e2e_extended_ms",
                "new",
                (("150000.0", 0), ("300000.0", 20), ("600000.0", 20), ("+Inf", 20)),
                **known,
            ),
        ],
        [rexpr(query(9, "B"), 150000, **known)],
    )
    return [routed, disagreement, mixed, shutdown, usage, tail, tail_overflow]


def scrape_and_engine_checks():
    delayed = [
        "_ _ _ _ _ 10000 _ 10080 _",
        "_ _ _ _ _ 10000 _ 11000 _",
        "_ _ _ _ _ _ 10000 _ 11500",
        "_ _ _ _ _ _ 10760 _ 11060",
    ]
    jobs = ("A", "A", "B", "B")
    flags = ("gateway_observed", "engine_native") * 2
    paired = test(
        "a staggered duplicate scrape cannot mix the two TPOT sources",
        [
            *[
                stream(
                    "aibrix_perf_paired_tpot_ms_total",
                    value,
                    job=job,
                    source=side,
                    instance="gw",
                    **east,
                    **(primary if job == "A" else {}),
                )
                for value, job, side in zip(delayed, jobs, flags, strict=True)
            ],
            reporting("gw", job="A", preferred=True, ticks="_ _ _ _ 1 1 _ 1 _"),
            reporting("gw", job="B", ticks="_ _ _ _ 1 _ 1 _ 1"),
        ],
        [rexpr(query(14, window="1m"), 0.08, at="2m", **east)],
    )
    # Each distinct backend series survives. A copy from the annotation job
    # is dropped before aggregation even if it has a larger extrapolated rate.
    prefill = test(
        "P/D prefill preserves backend series within the preferred scrape",
        [
            reporting("gw", preferred=True),
            reporting("gw", job="annotation"),
            *[
                stream(
                    "gateway_prefill_time_bucket_total",
                    f"0+{n}x48",
                    instance="gw",
                    job=job,
                    exported_namespace="models",
                    exported_pod=pod,
                    model="q",
                    cluster="east",
                    bucket="50-100ms",
                    **(primary if job == "monitor" else {}),
                )
                for n, pod, job in (
                    (30, "decode-0", "monitor"),
                    (45, "decode-1", "monitor"),
                    (60, "decode-1", "annotation"),
                )
            ],
        ],
        [rexpr(query(31), 5, cluster="east", model="q", bucket="50-100ms")],
    )
    dp_caps = {"cluster": "east", "instance": "decode:8000", "model_name": "q"}
    data_parallel = test(
        "data-parallel ranks contribute to the endpoint totals and histograms",
        [
            *[
                stream(
                    "vllm:num_requests_running", constant(count), engine=rank, **dp_caps
                )
                for rank, count in (("0", 3), ("1", 4))
            ],
            *[
                stream(
                    "vllm:kv_cache_usage_perc", constant(0.5), engine=rank, **dp_caps
                )
                for rank in ("0", "1")
            ],
            *[
                stream(
                    "vllm:generation_tokens_total",
                    f"0+{delta}x48",
                    engine=rank,
                    **dp_caps,
                )
                for rank, delta in (("0", 150), ("1", 90))
            ],
            *[
                stream(
                    "vllm:" + family + "_bucket",
                    f"0+{delta}x48",
                    engine=rank,
                    le=bound,
                    **dp_caps,
                )
                for family in (
                    "request_time_per_output_token_seconds",
                    "inter_token_latency_seconds",
                )
                for rank, bounds in (
                    ("0", (("0.01", 15), ("0.02", 15), ("+Inf", 15))),
                    ("1", (("0.01", 0), ("0.02", 3), ("+Inf", 3))),
                )
                for bound, delta in bounds
            ],
        ],
        [
            rexpr(
                query(18),
                16,
                cluster="east",
                model="q",
                serving_config="unattributed",
                gpu_type="unknown",
                engine="vllm",
                deployment_mode="unknown",
                bucket_order="2",
                concurrency_bucket="5-8",
                replica_load="2 / 5-8 / east /  /  / q / unattributed / unknown / vllm / unknown",
            ),
            rexpr(query(29, "A"), 17, cluster="east", model_name="q"),
            rexpr(query(29, "B"), 17, cluster="east", model_name="q"),
        ],
    )
    return [paired, prefill, data_parallel]


cases.extend(
    lookback_checks() + rollout_and_capacity_checks() + scrape_and_engine_checks()
)


def rollout_followups():
    cluster_model = {"cluster": "east", "model": "q", "status": "success"}
    availability = test(
        "a stopped preferred gateway scrape cannot mask a reporting fallback",
        [
            reporting("gw", job="primary", preferred=True, ticks="1+0x27 stale"),
            reporting("gw", job="annotation"),
            stream(
                "aibrix_perf_requests_completed_total",
                "0+150x27 stale",
                instance="gw",
                job="primary",
                route_state="routed",
                status="success",
                **east,
                **primary,
            ),
            completed(15, "gw", "annotation", east),
        ],
        [rexpr(query(2, "B"), 1, **cluster_model)],
    )
    fresh_primary = test(
        "a newly added preferred scrape does not displace a live full-window stream",
        [
            reporting(
                "gw",
                job="primary",
                preferred=True,
                ticks=" ".join(["_"] * 39 + ["1", "1"]),
            ),
            reporting("gw", job="annotation"),
            stream(
                "aibrix_perf_requests_completed_total",
                " ".join(["_"] * 39 + ["585", "600"]),
                instance="gw",
                job="primary",
                route_state="routed",
                status="success",
                **east,
                **primary,
            ),
            completed(15, "gw", "annotation", east),
        ],
        [rexpr(query(2, "B"), 1, **cluster_model)],
    )
    relabeled_monitor = test(
        "an in-place ServiceMonitor relabel cannot borrow the old stream's coverage",
        [
            reporting("gw", ticks="1+0x27 stale"),
            completed(15, "gw", "monitor", east, series="0+15x27 stale"),
            reporting("gw", preferred=True, ticks=" ".join(["_"] * 37 + ["1+0x3"])),
            completed(
                15,
                "gw",
                "monitor",
                dict(east, **primary),
                series=" ".join(["_"] * 37 + ["555+15x3"]),
            ),
            reporting("gw", job="annotation"),
            completed(15, "gw", "annotation", east),
        ],
        [rexpr(query(2, "B"), 1, **cluster_model)],
    )
    archived_cluster = test(
        "a newly labeled raw cohort replaces the equivalent clusterless heatmap rollup",
        [
            reporting("gw", ticks="1+0x288"),
            stream(
                "aibrix_perf_requests_arrived_total",
                "0+15x288",
                instance="gw",
                job="monitor",
                cluster="east",
                model="q",
                lora_adapter="",
            ),
            stream("aibrix:perf_requests_arrived:rate1h", "1+0x288", model="q"),
            stream("aibrix:perf_requests_arrived:rate1h", "2+0x288", model="historic"),
        ],
        [
            rexpr(f"last_over_time({query(32, model='q')})", 1, at="1h1m"),
            rexpr(f"last_over_time({query(32, model='historic')})", 2, at="1h1m"),
            rexpr(
                f"last_over_time({query(32, model='historic', history='aibrix_no_raw')})",
                2,
                at="1h1m",
            ),
        ],
    )
    archived_routing = test(
        "pre-route rollups do not duplicate a mixed-version completion cohort",
        [
            reporting("legacy", phase0=False),
            reporting("modern"),
            state(
                "decode-0",
                constant(1),
                "modern",
                **dict(east, deployment_mode="decode"),
            ),
            stream(
                "aibrix_perf_requests_completed_total",
                "0+15x48",
                instance="legacy",
                job="monitor",
                status="success",
                lora_adapter="",
                **east,
            ),
            completed(15, "modern", "monitor", east),
            # Put archived samples between new rule evaluations.
            stream(
                "aibrix:perf_requests_completed:rate5m",
                " ".join(["_", "2"] * 24),
                status="success",
                lora_adapter="",
                **east,
            ),
            stream(
                "aibrix:perf_requests_completed:rate5m",
                constant(3),
                status="success",
                lora_adapter="",
                **dict(east, model="archived"),
            ),
        ],
        [
            rexpr(query(2, "B", model="q"), 2, **cluster_model),
            rexpr(query(4, model="q"), 2, **east),
            rexpr(
                query(2, "B", model="archived", history="aibrix_no_raw"),
                3,
                **dict(cluster_model, model="archived"),
            ),
        ],
    )
    no_selected_rate = test(
        "samples on an unselected scrape do not hide a valid retained completion rate",
        [
            reporting("gw", preferred=True),
            reporting("gw", job="annotation"),
            completed(
                15,
                "gw",
                "monitor",
                dict(east, **primary),
                series=" ".join(["_"] * 40 + ["600"]),
            ),
            completed(
                15,
                "gw",
                "annotation",
                east,
                series=" ".join(["_"] * 39 + ["585", "600"]),
            ),
            stream(
                "aibrix:perf_requests_completed:rate5m",
                constant(1),
                status="success",
                lora_adapter="",
                **east,
            ),
        ],
        [rexpr(query(2, "B"), 1, **cluster_model)],
    )
    curve = dict(east, source="engine_native", concurrency_bucket="5-8")
    legacy_curve = {key: val for key, val in curve.items() if key != "cluster"}
    retired_curve = dict(legacy_curve, model="retired")
    old_rollups = [
        (16, "aibrix:perf_concurrency_ttft_ms:mean5m", 30),
        (17, "aibrix:perf_concurrency_tpot_ms:mean5m", 250),
        (33, "aibrix:perf_concurrency_decode_throughput_tok_per_s:mean5m", 18),
    ]
    curve_rollouts = test(
        "clusterless concurrency rollups yield to their equivalent active cohort",
        [
            reporting("gw"),
            *[
                stream(
                    "aibrix_perf_concurrency_" + suffix,
                    f"0+{increment}x48",
                    instance="gw",
                    job="monitor",
                    **curve,
                )
                for suffix, increment in (
                    ("ttft_ms_sum", 300),
                    ("ttft_count", 10),
                    ("tpot_ms_sum", 2500),
                    ("tpot_count", 10),
                    ("running_sum", 45),
                )
            ],
            *[
                stream(metric, constant(value), **attrs)
                for _, metric, value in old_rollups
                for attrs in (legacy_curve, retired_curve)
            ],
        ],
        [
            rexpr(
                query(panel, model=model, history=history),
                value,
                **attrs,
                bucket_order="2",
                replica_load=f"2 / 5-8 / {cluster} /  /  / {model} / d / H100 / vllm / disaggregated / engine_native",
            )
            for panel, _, value in old_rollups
            for model, attrs, cluster, history in (
                ("q", curve, "east", "aibrix"),
                ("retired", retired_curve, "", "aibrix_no_raw"),
            )
        ],
    )
    legacy = dict(east, deployment_mode="aggregated", serving_config="unattributed")
    unattributed = test(
        "successful legacy traffic attributed to a known pool survives a rollout",
        [
            reporting("legacy", phase0=False),
            stream(
                "aibrix_gateway_ready_replicas",
                constant(1),
                instance="legacy",
                job="monitor",
                **legacy,
            ),
            stream(
                "aibrix_perf_requests_completed_total",
                "0+30x48",
                instance="legacy",
                job="monitor",
                status="success",
                **legacy,
            ),
        ],
        [rexpr(query(4), 2, **legacy)],
    )
    return [
        availability,
        fresh_primary,
        relabeled_monitor,
        archived_cluster,
        archived_routing,
        no_selected_rate,
        curve_rollouts,
        unattributed,
    ]


cases.extend(rollout_followups())


def scrape_upgrade_and_ha_checks():
    arrived = "aibrix_perf_requests_arrived_total"
    marker = "aibrix_gateway_capacity_reporting"
    target = {
        "cluster": "east",
        "instance": "gateway:8080",
        "job": "aibrix-gateway-plugins",
    }
    monitor = dict(target, service="aibrix-gateway-plugins", endpoint="metrics")
    offered = {"cluster": "east", "model": "q"}
    stable_monitor = test(
        "the existing ServiceMonitor target has one continuous counter across upgrade",
        [
            stream(marker, "1+0x6000", **monitor),
            stream(arrived, "0+15x6000", model="q", **monitor),
        ],
        [
            rexpr(query(2, window=window), 1, at="1d5m", **offered)
            for window in ("5m", "1h", "1d")
        ],
    )
    first_heartbeat = test(
        "the first capacity heartbeat does not hide the existing scrape history",
        [
            stream(marker, " ".join(["_"] * 40 + ["1+0x8"]), **monitor),
            stream("aibrix_gateway_ready_replicas", constant(2), model="q", **monitor),
            stream(arrived, "0+15x48", model="q", **monitor),
        ],
        [rexpr(query(2), 1, **offered)],
    )
    slower_monitors = []
    for service in ("aibrix-gateway-plugins", "gateway-plugins"):
        labels = dict(monitor, service=service, job=service)
        slow_samples = " ".join(
            [sample for t in range(24) for sample in (str(30 * t), "_")] + ["720"]
        )
        faster = dict(target, job="annotations")
        slower_monitors.append(
            test(
                f"the ServiceMonitor for {service} takes precedence using existing labels",
                [
                    stream(marker, " ".join(["1", "_"] * 24 + ["1"]), **labels),
                    stream(arrived, slow_samples, model="q", **labels),
                    stream(marker, constant(1), **faster),
                    stream(arrived, "0+30x48", model="q", **faster),
                ],
                [rexpr(query(2), 1, **offered)],
            )
        )
    replicated_scrapes = []
    for replica_label in ("prometheus_replica", "__replica__"):
        sources = [
            (
                dict(monitor, prometheus="observability/main", **{replica_label: "r0"}),
                15,
            ),
            (
                dict(monitor, prometheus="observability/main", **{replica_label: "r1"}),
                15,
            ),
            (dict(monitor, cluster="west", **{replica_label: "r0"}), 30),
        ]
        expected = [(offered, 1), (dict(offered, cluster="west"), 2)]
        replicated_scrapes.append(
            test(
                f"raw and recorded counters elect one {replica_label} per target and cluster",
                [
                    sample
                    for labels, increment in sources
                    for sample in (
                        stream(marker, constant(1), **labels),
                        stream(arrived, f"0+{increment}x48", model="q", **labels),
                    )
                ],
                [many(query(2), expected)],
            )
        )

    fresh = {"prometheus": "observability/main", "prometheus_replica": "fresh"}
    older = dict(fresh, prometheus_replica="older")
    usage = dict(east, model="archive", token_type="input")
    capacity = dict(east, model="archive", deployment_mode="decode")
    samples = [
        stream(
            "aibrix:gateway_capacity_reporting:present",
            constant(1),
            cluster="east",
            **fresh,
        ),
        stream(
            "aibrix:gateway_capacity_reporting:present",
            "1+0x38",
            cluster="east",
            **older,
        ),
    ]
    for source, total, count in ((fresh, 30, 3), (older, 60, 2)):
        samples.extend(
            (
                stream(
                    "aibrix:perf_requests_arrived:rate5m",
                    constant(2),
                    cluster="east",
                    model="archive",
                    **source,
                ),
                stream(
                    "aibrix:perf_requests_completed_by_route:rate5m",
                    constant(2),
                    **dict(east, model="archive"),
                    status="success",
                    route_state="routed",
                    **source,
                ),
                stream(
                    "aibrix:gateway_ready_replicas:max",
                    constant(1),
                    **capacity,
                    **source,
                ),
                stream(
                    "aibrix:perf_token_usage_sum:rate5m",
                    constant(total),
                    **usage,
                    **source,
                ),
                stream(
                    "aibrix:perf_token_usage_count:rate5m",
                    constant(count),
                    **usage,
                    **source,
                ),
                stream(
                    "aibrix:perf_requests_arrived:rate5m",
                    constant(3),
                    cluster="west",
                    model="archive",
                    **source,
                ),
            )
        )
    archive_opts = {"model": "archive", "history": "aibrix_no_raw"}
    replicated_rollups = test(
        "separately persisted HA rollups share a replica and retain unmarked history",
        samples,
        [
            many(
                query(2, **archive_opts),
                [
                    (dict(offered, model="archive"), 2),
                    (dict(offered, cluster="west", model="archive"), 3),
                ],
            ),
            rexpr(query(4, **archive_opts), 2, **dict(east, model="archive")),
            rexpr(
                query(20, **archive_opts),
                10,
                cluster="east",
                model="archive",
                serving_config="d",
            ),
        ],
    )
    legacy_archives = []
    for anchor, window in (
        ("aibrix:gateway_ready_replicas:max", "5m"),
        ("aibrix:perf_requests_arrived:rate1h", "1h"),
    ):
        inputs = []
        for source, ticks, hits, eligible in (
            (fresh, constant(1), 80, 100),
            (older, "1+0x38", 20, 200),
        ):
            inputs.extend(
                (
                    stream(anchor, ticks, **east, **source),
                    stream(
                        f"aibrix:perf_tokens:rate{window}",
                        constant(hits),
                        **east,
                        **source,
                        token_type="cached_input",
                    ),
                    stream(
                        f"aibrix:perf_tokens:rate{window}",
                        constant(eligible),
                        **east,
                        **source,
                        token_type="input_with_cache_metrics",
                    ),
                )
            )
        legacy_archives.append(
            test(
                f"older HA archives elect one source from {anchor}",
                inputs,
                [
                    rexpr(
                        query(21, window=window, history="aibrix_no_raw"),
                        0.8,
                        cluster="east",
                        model="q",
                        serving_config="d",
                    ),
                ],
            )
        )
    return [
        stable_monitor,
        first_heartbeat,
        *slower_monitors,
        *replicated_scrapes,
        replicated_rollups,
        *legacy_archives,
    ]


cases.extend(scrape_upgrade_and_ha_checks())


archive_federation_cases = []


def baseline_acceptance_checks():
    arrived = "aibrix_perf_requests_arrived_total"
    marker = "aibrix_gateway_capacity_reporting"
    offered = {"cluster": "east", "model": "q"}
    raw_samples = []
    rollups = []
    for installation, amount in (("edge", 15), ("core", 30)):
        source = {
            "cluster": "east",
            "prometheus": installation,
            "prometheus_replica": "0",
        }
        labels = dict(source, instance=installation, job="monitor")
        raw_samples.extend(
            (
                stream(marker, constant(1), **labels),
                stream(arrived, f"0+{amount}x48", model="q", **labels),
            )
        )
        rollups.extend(
            (
                stream(
                    "aibrix:gateway_capacity_reporting:present",
                    constant(1),
                    **source,
                    __tenant_id__="phase0-raw",
                ),
                stream(
                    "aibrix:perf_requests_arrived:rate5m",
                    constant(amount // 15),
                    model="q",
                    __tenant_id__="phase0-5m",
                    **source,
                ),
            )
        )
    installations = test(
        "disjoint Prometheus installations in a cluster contribute their traffic",
        raw_samples + rollups,
        [
            rexpr(query(2, history=history), 3, **offered)
            for history in ("aibrix", "aibrix_no_raw")
        ],
    )
    partial_rollups = test(
        "one installation's partial archive does not replace complete raw traffic",
        raw_samples + rollups[:2],
        [rexpr(query(2), 3, **offered)],
    )
    paired_samples = []
    for installation, covered, cached in (("edge", 10, 5), ("core", 30, 6)):
        source = {"prometheus": installation, "prometheus_replica": "0"}
        target = dict(source, instance=installation, job="monitor")
        paired_samples.append(stream(marker, constant(1), cluster="east", **target))
        for token_type, amount in (
            ("input_with_cache_metrics", covered),
            ("cached_input", cached),
        ):
            paired_samples.append(
                stream(
                    "aibrix_perf_tokens_total",
                    f"0+{15 * amount}x48",
                    **target,
                    **east,
                    token_type=token_type,
                )
            )
            if installation == "edge":
                paired_samples.append(
                    stream(
                        "aibrix:perf_tokens:rate5m",
                        constant(amount),
                        **source,
                        **east,
                        token_type=token_type,
                    )
                )
    partial_pair = test(
        "a traffic ratio uses the mode covering both installations",
        paired_samples,
        [rexpr(query(21), 0.275, cluster="east", model="q", serving_config="d")],
    )
    newest = {"prometheus": "main", "prometheus_replica": "fresh"}
    older = dict(newest, prometheus_replica="older")
    complete_pair = test(
        "an incomplete HA archive cannot contribute one side of a ratio",
        [
            stream(
                "aibrix:gateway_capacity_reporting:present",
                constant(1),
                cluster="east",
                **newest,
            ),
            stream(
                "aibrix:gateway_capacity_reporting:present",
                "1+0x38",
                cluster="east",
                **older,
            ),
            stream(
                "aibrix:perf_tokens:rate5m",
                constant(80),
                token_type="cached_input",
                **east,
                **newest,
            ),
            stream(
                "aibrix:perf_tokens:rate5m",
                constant(20),
                token_type="cached_input",
                **east,
                **older,
            ),
            stream(
                "aibrix:perf_tokens:rate5m",
                constant(50),
                token_type="input_with_cache_metrics",
                **east,
                **older,
            ),
        ],
        [
            rexpr(
                query(21, history="aibrix_no_raw"),
                0.4,
                cluster="east",
                model="q",
                serving_config="d",
            )
        ],
    )
    old = {"cluster": "east", "instance": "gw", "job": "annotations"}
    new = dict(old, job="monitor", service="aibrix-gateway-plugins", endpoint="metrics")
    handoff = test(
        "the same counter remains continuous through an annotation-to-monitor handoff",
        [
            stream(marker, "1+0x120 stale", **old),
            stream(arrived, "0+15x120 stale", model="q", **old),
            stream(marker, " ".join(["_"] * 121 + ["1+0x124"]), **new),
            stream(arrived, " ".join(["_"] * 121 + ["1815+15x124"]), model="q", **new),
        ],
        [rexpr(query(2, window="1h"), 1, at="1h", **offered)],
    )
    size_values = []
    for token_type in ("input", "output"):
        size_values.extend(
            stream(
                "aibrix_perf_request_usage_tokens_bucket",
                f"0+{count}x48",
                instance="gw",
                job="monitor",
                le=le,
                token_type=token_type,
                **east,
            )
            for le, count in (("0", 0), ("128", 10), ("256", 20), ("+Inf", 20))
        )
    distributions = test(
        "token size percentiles use mergeable bucket counts",
        [reporting("gw"), *size_values],
        [
            rexpr(query(35, "A"), 128, **east),
            rexpr(query(35, "C"), 243.2, **east),
            rexpr(query(36, "D"), 253.44, **east),
        ],
    )
    archived_size = []
    for replica, ticks, omit in (
        ("older", "1+0x38", ()),
        ("fresh", constant(1), ("1", "8", "32", "128")),
    ):
        identity = {"prometheus": "main", "prometheus_replica": replica}
        archived_size.append(
            stream(
                "aibrix:gateway_capacity_reporting:present",
                ticks,
                cluster="east",
                **identity,
            )
        )
        for bound, value in (
            ("0", 0),
            ("1", 0),
            ("8", 0),
            ("32", 0),
            ("128", 18),
            ("256", 20),
            ("512", 20),
            ("+Inf", 20),
        ):
            if bound in omit:
                continue
            # A Prometheus upgrade may also change the textual spelling of
            # an identical numerical bucket boundary on one HA replica.
            le = bound + ".0" if replica == "fresh" and bound != "+Inf" else bound
            archived_size.append(
                stream(
                    "aibrix:perf_request_usage_tokens_bucket:rate5m",
                    constant(value),
                    **east,
                    **identity,
                    le=le,
                    token_type="input",
                )
            )
    complete_histogram = test(
        "the older complete HA token histogram wins over a fresher partial one",
        archived_size,
        [rexpr(query(35, history="aibrix_no_raw"), 85.3333, **east)],
    )
    tail_raw = []
    tail_archive = []
    for group, extended, bounds in (
        ("edge", False, (("1000", 0), ("150000", 10), ("+Inf", 10))),
        (
            "core",
            True,
            (("1000", 0), ("150000", 0), ("300000", 10), ("600000", 10), ("+Inf", 10)),
        ),
    ):
        identity = {"prometheus": group, "prometheus_replica": "0"}
        target = dict(identity, instance=group, job="monitor")
        tail_raw.append(stream(marker, constant(1), cluster="east", **target))
        tail_archive.append(
            stream(
                "aibrix:gateway_capacity_reporting:present",
                constant(1),
                cluster="east",
                **identity,
            )
        )
        for stem in ("gateway_e2e", "generation"):
            raw_metric = (
                f"aibrix_perf_{stem}{'_extended' if extended else ''}_ms_bucket"
            )
            recording = (
                f"aibrix:perf_{stem}_ms_bucket:{'extended_' if extended else ''}rate5m"
            )
            for le, value in bounds:
                tail_raw.append(
                    stream(raw_metric, f"0+{15 * value}x48", **east, **target, le=le)
                )
                tail_archive.append(
                    stream(recording, constant(value), **east, **identity, le=le)
                )
    tail_mixed_raw = test(
        "common tail bounds cover both legacy and extended-only raw targets",
        tail_raw,
        [rexpr(query(9, "B"), 285000, **east), rexpr(query(13, "D"), 285000, **east)],
    )
    tail_mixed_archive = test(
        "common tail bounds cover both legacy and extended-only archive groups",
        tail_archive,
        [
            rexpr(query(9, "B", history="aibrix_no_raw"), 285000, **east),
            rexpr(query(13, "D", history="aibrix_no_raw"), 285000, **east),
        ],
    )
    agg_pool = dict(east, deployment_mode="aggregated")
    unknown = dict(agg_pool, model="no-allocation")

    def gpu(pod, instance, count, attrs):
        return stream(
            "aibrix_gateway_backend_gpu_devices",
            constant(count),
            instance=instance,
            backend_namespace="models",
            backend_pod=pod,
            backend_uid=pod,
            **attrs,
        )

    gpu_efficiency = test(
        "GPU capacity deduplicates physical backends and excludes unknown allocation",
        [
            reporting("gwA"),
            reporting("gwB"),
            state("a", constant(1), "gwA", **agg_pool),
            state("a", constant(1), "gwB", **agg_pool),
            gpu("a", "gwA", 2, agg_pool),
            gpu("a", "gwB", 2, agg_pool),
            state("b", constant(1), "gwA", **unknown),
            completed(15, "gwA", "monitor", agg_pool),
            completed(15, "gwA", "monitor", unknown),
            stream(
                "aibrix_perf_tokens_total",
                "0+150x48",
                instance="gwA",
                job="monitor",
                token_type="output",
                **agg_pool,
            ),
            stream(
                "aibrix_perf_tokens_total",
                "0+150x48",
                instance="gwA",
                job="monitor",
                token_type="output",
                **unknown,
            ),
            *[
                stream(
                    "DCGM_FI_DEV_GPU_UTIL",
                    constant(value),
                    cluster="east",
                    namespace="models",
                    pod="a",
                    UUID=uid,
                    prometheus_replica=replica,
                )
                for uid, value in (("gpu-a", 50), ("gpu-b", 100))
                for replica in ("r0", "r1")
            ],
        ],
        [
            rexpr(query(40), 2, **agg_pool),
            rexpr(query(37), 5, **agg_pool),
            rexpr(query(38), 0.5, **agg_pool),
            rexpr(query(39), 0.75, **agg_pool),
        ],
    )
    pd_prefill = dict(east, deployment_mode="prefill")
    pd_decode = dict(east, deployment_mode="decode")
    pds = []
    for pod, attrs, metric, delta in (
        ("prefill-0", pd_prefill, "vllm:prompt_tokens_total", 30),
        ("decode-0", pd_decode, "vllm:generation_tokens_total", 60),
    ):
        pds.extend(
            (
                state(pod, constant(1), "gw", **attrs),
                gpu(pod, "gw", 2, attrs),
                stream(
                    metric,
                    f"0+{delta}x48",
                    cluster="east",
                    namespace="models",
                    pod=pod,
                    instance=pod,
                    model_name="q",
                    engine="0",
                ),
            )
        )
        pds.extend(
            stream(
                "vllm:request_queue_time_seconds_bucket",
                f"0+{count}x48",
                cluster="east",
                namespace="models",
                pod=pod,
                instance=pod,
                model_name="q",
                engine="0",
                le=le,
            )
            for le, count in (("0.01", 10), ("0.02", 20), ("+Inf", 20))
        )
    pd_roles = test(
        "native P/D throughput and queue metrics are joined to the correct serving role",
        [reporting("gw"), *pds],
        [
            rexpr(query(41), 2, **pd_prefill),
            rexpr(query(41, "B"), 4, **pd_decode),
            many(query(42, "B"), [(pd_prefill, 19), (pd_decode, 19)]),
            rexpr(query(37, "B"), 1, **pd_prefill),
        ],
    )
    replaced = []
    for pod, states, values in (
        ("old-prefill", "1+0x120 stale", "0+15x120 stale"),
        (
            "new-prefill",
            " ".join(["_"] * 121 + ["1+0x124"]),
            " ".join(["_"] * 121 + ["0+15x124"]),
        ),
    ):
        replaced.extend(
            (
                state(pod, states, "gw", **pd_prefill),
                stream(
                    "vllm:prompt_tokens_total",
                    values,
                    cluster="east",
                    namespace="models",
                    pod=pod,
                    instance=pod,
                    model_name="q",
                    engine="0",
                ),
            )
        )
    historical_role = test(
        "a deleted P/D pod retains its role attribution within the window",
        [reporting("gw", ticks="1+0x245"), *replaced],
        [rexpr(query(41, window="1h"), 1, at="1h", **pd_prefill)],
    )

    capacity_archive = []
    capacity_raw = []
    for group, devices, tokens in (("edge", 2, 20), ("core", 3, 30)):
        identity = {"prometheus": group, "prometheus_replica": "0"}
        target = dict(identity, instance=group, job="monitor")
        capacity_raw.extend(
            (
                stream(marker, constant(1), cluster="east", **target),
                stream(
                    "aibrix_gateway_backend_ready",
                    constant(1),
                    **agg_pool,
                    **target,
                    backend_namespace="models",
                    backend_pod=group,
                    backend_uid=group,
                ),
                stream(
                    "aibrix_gateway_backend_gpu_devices",
                    constant(devices),
                    **agg_pool,
                    **target,
                    backend_namespace="models",
                    backend_pod=group,
                    backend_uid=group,
                ),
                stream(
                    "aibrix_perf_tokens_total",
                    f"0+{tokens * 15}x48",
                    token_type="output",
                    **agg_pool,
                    **target,
                ),
            )
        )
        capacity_archive.extend(
            (
                stream(
                    "aibrix:gateway_capacity_reporting:present",
                    constant(1),
                    cluster="east",
                    **identity,
                ),
                stream(
                    "aibrix:gateway_ready_gpu_devices:sum",
                    constant(devices),
                    **agg_pool,
                    **identity,
                ),
                stream(
                    "aibrix:gateway_ready_gpu_devices:avg5m",
                    constant(devices),
                    **agg_pool,
                    **identity,
                ),
                stream(
                    "aibrix:perf_tokens:rate5m",
                    constant(tokens),
                    token_type="output",
                    **agg_pool,
                    **identity,
                ),
            )
        )
    union_gpu = test(
        "auto uses the physical GPU union rather than a source-local capacity aggregate",
        capacity_raw + capacity_archive,
        [rexpr(query(40), 5, **agg_pool), rexpr(query(37), 10, **agg_pool)],
    )
    ambiguous_gpu = test(
        "source-local archived GPU capacities cannot establish an exact cluster denominator",
        capacity_archive,
        [
            rexpr(query(40, history="aibrix_no_raw")),
            rexpr(query(37, history="aibrix_no_raw")),
        ],
    )
    partial_gpu = test(
        "partial raw Pod coverage cannot divide complete archival token traffic",
        capacity_raw[:4] + capacity_archive,
        [rexpr(query(40)), rexpr(query(37))],
    )
    central_gpu = []
    for capacity_name, scope_name, tenant in (
        (
            "aibrix:gateway_ready_gpu_devices:sum",
            "aibrix:gateway_capacity_source:present",
            "phase0-raw",
        ),
        (
            "aibrix:gateway_ready_gpu_devices:avg5m",
            "aibrix:gateway_capacity_source:present5m",
            "phase0-5m",
        ),
    ):
        central_gpu.append(
            stream(capacity_name, constant(5), **agg_pool, __tenant_id__=tenant)
        )
        central_gpu.extend(
            stream(
                scope_name,
                constant(1),
                **agg_pool,
                __tenant_id__=tenant,
                observed_prometheus=group,
            )
            for group in ("edge", "core")
        )
    gpu_central_checks = [
        rexpr(query(panel, history=history), value, **agg_pool)
        for panel, value in ((40, 5), (37, 10))
        for history in ("aibrix", "aibrix_no_raw")
    ]
    # On a federated query endpoint the named traffic archives may coexist
    # with a cluster-wide capacity archive without any local rule evaluator.
    archive_federation_cases.append(
        test(
            "a complete central GPU archive covers partial raw Pod identities",
            capacity_raw[:4] + capacity_archive + central_gpu,
            gpu_central_checks,
        )
    )
    central_gpu_rollups = test(
        "complete cluster-wide GPU and traffic rollups cover partial raw Pod identities",
        capacity_raw[:4]
        + capacity_archive
        + central_gpu
        + [
            stream(
                "aibrix:perf_tokens:rate5m",
                constant(50),
                **agg_pool,
                token_type="output",
                __tenant_id__="phase0-5m",
            )
        ],
        gpu_central_checks,
    )
    replica_archive = []
    replica_raw = {}
    replica_pools = (agg_pool, pd_prefill)
    for group, count in (("edge", 1), ("core", 2)):
        identity = {"prometheus": group, "prometheus_replica": "0"}
        target = dict(identity, instance=group, job="monitor")
        replica_raw[group] = [stream(marker, constant(1), cluster="east", **target)]
        replica_archive.append(
            stream(
                "aibrix:gateway_capacity_reporting:present",
                constant(1),
                cluster="east",
                **identity,
            )
        )
        for attrs in replica_pools:
            for metric in (
                "aibrix:gateway_ready_replicas:max",
                "aibrix:gateway_ready_replicas:avg5m",
            ):
                replica_archive.append(
                    stream(metric, constant(count), **attrs, **identity)
                )
            for i in range(count):
                pod = f"{group}-{attrs['deployment_mode']}-{i}"
                replica_raw[group].append(
                    stream(
                        "aibrix_gateway_backend_ready",
                        constant(1),
                        **attrs,
                        **target,
                        backend_namespace="models",
                        backend_pod=pod,
                        backend_uid=pod,
                    )
                )
    partial_replicas = test(
        "partial raw replica capacity cannot stand in for an unknown physical union",
        replica_raw["edge"] + replica_archive,
        [
            rexpr(query(panel, history=history))
            for panel in (3, 26)
            for history in ("aibrix", "aibrix_no_raw")
        ],
    )
    partial_larger_replica_view = test(
        "a central capacity rule still needs scope when the visible local count is the largest",
        replica_raw["core"] + replica_archive,
        [
            rexpr(query(panel, history=history))
            for panel in (3, 26)
            for history in ("aibrix", "aibrix_no_raw")
        ],
    )
    complete_replicas = test(
        "complete raw replica coverage uses the actual Pod identity union",
        replica_raw["edge"] + replica_raw["core"] + replica_archive,
        [
            many(query(3), [(attrs, 3) for attrs in replica_pools]),
            rexpr(query(26), 3, **pd_prefill),
        ],
    )
    central_capacity = []
    for attrs in replica_pools:
        for capacity_name, scope_name, tenant in (
            (
                "aibrix:gateway_ready_replicas:max",
                "aibrix:gateway_capacity_source:present",
                "phase0-raw",
            ),
            (
                "aibrix:gateway_ready_replicas:avg5m",
                "aibrix:gateway_capacity_source:present5m",
                "phase0-5m",
            ),
        ):
            central_capacity.append(
                stream(capacity_name, constant(3), **attrs, __tenant_id__=tenant)
            )
            central_capacity.extend(
                stream(
                    scope_name,
                    constant(1),
                    **attrs,
                    __tenant_id__=tenant,
                    observed_prometheus=group,
                )
                for group in ("edge", "core")
            )
    complete_central_replicas = test(
        "a compatible cluster-wide capacity archive can cover incomplete raw sources",
        replica_raw["edge"] + replica_archive + central_capacity,
        [
            many(query(3, history=history), [(attrs, 3) for attrs in replica_pools])
            for history in ("aibrix", "aibrix_no_raw")
        ],
    )
    average_archive = []
    for group, value in (("edge", 1), ("core", 0)):
        identity = {"prometheus": group, "prometheus_replica": "0"}
        average_archive.extend(
            (
                stream(
                    "aibrix:gateway_capacity_reporting:present5m",
                    constant(1),
                    cluster="east",
                    **identity,
                ),
                stream(
                    "aibrix:gateway_ready_replicas:avg5m",
                    constant(value),
                    **agg_pool,
                    **identity,
                ),
                stream(
                    "aibrix:perf_requests_completed_by_route:rate5m",
                    constant(value),
                    **agg_pool,
                    **identity,
                    route_state="routed",
                    status="success",
                ),
                stream(
                    "aibrix:gateway_capacity_source:present5m",
                    constant(1),
                    **agg_pool,
                    observed_prometheus=group,
                    __tenant_id__="phase0-5m",
                ),
            )
        )
    average_archive.append(
        stream(
            "aibrix:gateway_ready_replicas:avg5m",
            constant(0.5),
            **agg_pool,
            __tenant_id__="phase0-5m",
        )
    )
    central_average = test(
        "a valid cluster-wide average can be lower than an installation's shorter reporting average",
        average_archive,
        [
            rexpr(query(3, history="aibrix_no_raw"), 0.5, **agg_pool),
            rexpr(query(4, history="aibrix_no_raw"), 2, **agg_pool),
        ],
    )
    incomplete_gpu = test(
        "mixed legacy and upgraded observations cannot establish GPU allocation coverage",
        [
            reporting("modern"),
            reporting("legacy", phase0=False),
            state("known", constant(1), "modern", **agg_pool),
            gpu("known", "modern", 1, agg_pool),
            stream(
                "aibrix_gateway_ready_replicas",
                constant(1),
                instance="legacy",
                job="monitor",
                **agg_pool,
            ),
            *[
                stream(
                    "aibrix_perf_tokens_total",
                    "0+15x48",
                    instance=instance,
                    job="monitor",
                    token_type="output",
                    **agg_pool,
                )
                for instance in ("modern", "legacy")
            ],
        ],
        [rexpr(query(37)), rexpr(query(40))],
    )
    return [
        installations,
        partial_rollups,
        partial_pair,
        complete_pair,
        handoff,
        distributions,
        complete_histogram,
        tail_mixed_raw,
        tail_mixed_archive,
        gpu_efficiency,
        pd_roles,
        historical_role,
        union_gpu,
        ambiguous_gpu,
        partial_gpu,
        central_gpu_rollups,
        partial_replicas,
        partial_larger_replica_view,
        complete_replicas,
        complete_central_replicas,
        central_average,
        incomplete_gpu,
    ]


cases.extend(baseline_acceptance_checks())


def final_review_regressions():
    route = {**east, "status": "success", "lora_adapter": ""}
    decode = dict(east, deployment_mode="decode")
    completion = {"cluster": "east", "model": "q", "status": "success"}
    legacy_name = "aibrix:perf_requests_completed:rate5m"
    modern_name = "aibrix:perf_requests_completed_by_route:rate5m"
    mixed = test(
        "legacy and route-aware archives from disjoint installations are additive",
        [
            stream(legacy_name, constant(10), prometheus="edge", **route),
            stream(legacy_name, constant(20), prometheus="core", **route),
            stream(
                modern_name,
                constant(20),
                prometheus="core",
                route_state="routed",
                **route,
            ),
        ],
        [rexpr(query(2, "B", history="aibrix_no_raw"), 30, **completion)],
    )

    attrs = {"cluster": "east", "instance": "same:8080", "prometheus": "main"}
    old = dict(
        attrs, job="monitor", service="aibrix-gateway-plugins", endpoint="metrics"
    )
    new = dict(attrs, job="annotations")
    stopped = test(
        "a stopped primary without stale markers cannot shadow a fresh scrape",
        [
            stream("aibrix_gateway_capacity_reporting", "1+0x32", **old),
            stream("aibrix_perf_requests_arrived_total", "0+15x32", model="q", **old),
            stream("aibrix_gateway_capacity_reporting", constant(1), **new),
            stream(
                "aibrix_perf_requests_arrived_total",
                "0+15x32 630+150x15",
                model="q",
                **new,
            ),
        ],
        [rexpr(query(2), 4.7895, cluster="east", model="q")],
    )

    history = dict(decode, model="historical-pd", deployment_mode="prefill")
    variable = next(v for v in d["templating"]["list"] if v["name"] == "model")
    discover = (
        interpolate(variable["definition"])
        .removeprefix("query_result(")
        .removesuffix(")")
    )
    archived_discovery = test(
        "historical P/D-only model is discoverable after raw expiration",
        [
            stream("aibrix:gateway_ready_replicas:avg1d", constant(1), **history),
            stream("aibrix:perf_pd_prefill_tokens:rate1d", constant(25), **history),
        ],
        [
            rexpr(query(3, window="1d", history="aibrix_no_raw"), 1, **history),
            rexpr(discover, 1, model="historical-pd"),
        ],
    )

    geo = {"region": "us-west", "vdc": "vdc-1"}
    archive_id = {
        "prometheus": "main",
        "prometheus_replica": "r0",
        "__tenant_id__": "phase0-5m",
    }
    archive_traffic = [
        stream(modern_name, constant(2), route_state="routed", **route, **archive_id),
        stream(
            "aibrix:gateway_ready_replicas:avg5m", constant(2), **decode, **archive_id
        ),
        stream(
            "aibrix:gateway_ready_gpu_devices:avg5m",
            constant(2),
            **decode,
            **archive_id,
        ),
        stream(
            "aibrix:perf_tokens:rate5m",
            constant(100),
            token_type="output",
            **east,
            **archive_id,
        ),
    ]
    regional_archives = test(
        "region and vdc are preserved on archived ratios",
        [
            stream(
                modern_name,
                constant(2),
                route_state="routed",
                **route,
                **archive_id,
                **geo,
            ),
            stream(
                "aibrix:gateway_ready_replicas:avg5m",
                constant(1),
                **decode,
                **archive_id,
                **geo,
            ),
            stream(
                "aibrix:gateway_ready_gpu_devices:avg5m",
                constant(2),
                **decode,
                **archive_id,
                **geo,
            ),
            stream(
                "aibrix:perf_tokens:rate5m",
                constant(100),
                token_type="output",
                **east,
                **archive_id,
                **geo,
            ),
        ],
        [
            rexpr(query(2, "B", history="aibrix_no_raw"), 2, **completion, **geo),
            rexpr(query(4, history="aibrix_no_raw"), 2, **east, **geo),
            rexpr(query(37, history="aibrix_no_raw"), 50, **east, **geo),
            rexpr(query(38, history="aibrix_no_raw"), 1, **east, **geo),
            rexpr(query(2, "B", region="us-east", history="aibrix_no_raw")),
        ],
    )
    regional_raw = []
    regions = []
    for region, vdc, rate in (("us-west", "vdc-1", 1), ("us-east", "vdc-2", 2)):
        labels = {
            "cluster": "east",
            "region": region,
            "vdc": vdc,
            "instance": "same",
            "job": "monitor",
            "prometheus": vdc,
        }
        regional_raw.extend(
            [
                stream("aibrix_gateway_capacity_reporting", constant(1), **labels),
                stream(
                    "aibrix_perf_requests_arrived_total",
                    f"0+{15 * rate}x48",
                    model="q",
                    **labels,
                ),
            ]
        )
        regions.append(
            ({"cluster": "east", "model": "q", "region": region, "vdc": vdc}, rate)
        )
    geographical_sources = test(
        "central and raw aggregation preserve geography even for identical cluster names and endpoints",
        regional_raw,
        [many(query(2), regions)],
    )

    ha_inputs = []
    for replica, ticks in (("old", "1+0x38"), ("new", constant(1))):
        identity = {"prometheus": "main", "prometheus_replica": replica}
        ha_inputs.extend(
            [
                stream(
                    "aibrix:gateway_capacity_reporting:present",
                    ticks,
                    cluster="east",
                    **identity,
                ),
                stream(
                    "aibrix:perf_tokens:rate5m",
                    constant(100),
                    token_type="input",
                    **east,
                    **identity,
                ),
                stream(
                    "aibrix:perf_field_observation:rate5m",
                    constant(6 if replica == "old" else 10),
                    cluster="east",
                    model="q",
                    field="ttft",
                    source="engine_native",
                    status="missing",
                    **identity,
                ),
            ]
        )
        if replica == "old":
            ha_inputs.extend(
                [
                    stream(
                        "aibrix:perf_tokens:rate5m",
                        constant(40),
                        token_type="input_with_cache_metrics",
                        **east,
                        **identity,
                    ),
                    stream(
                        "aibrix:perf_field_observation:rate5m",
                        constant(4),
                        cluster="east",
                        model="q",
                        field="ttft",
                        source="engine_native",
                        status="observed",
                        **identity,
                    ),
                ]
            )
    complete_ha = test(
        "prefer a complete HA coverage pair over a fresher denominator alone",
        ha_inputs,
        [
            rexpr(
                query(22, history="aibrix_no_raw"),
                0.4,
                cluster="east",
                model="q",
                serving_config="d",
            ),
            rexpr(
                query(27, history="aibrix_no_raw"),
                0.4,
                cluster="east",
                model="q",
                field="ttft",
                source="engine_native",
            ),
        ],
    )

    inputs = []
    for installation, rate, active in (("edge", 2, True), ("core", 3, False)):
        named = {
            "cluster": "east",
            "prometheus": installation,
            "prometheus_replica": "r0",
        }
        raw_identity = {
            "cluster": "east",
            "prometheus": installation,
            "instance": "gw-" + installation,
            "job": "monitor",
        }
        inputs.extend(
            [
                stream(
                    "aibrix:perf_requests_arrived:rate5m",
                    f"{rate}+0x56",
                    model="q",
                    **named,
                ),
                stream("aibrix:gateway_capacity_reporting:present", "1+0x56", **named),
                stream(
                    "aibrix_gateway_capacity_reporting",
                    "1+0x56" if active else "1+0x24 stale",
                    **raw_identity,
                ),
                stream(
                    "aibrix_perf_requests_arrived_total",
                    f"0+{15 * rate}x56" if active else f"0+{15 * rate}x24 stale",
                    model="q",
                    **raw_identity,
                ),
            ]
        )
    central_outage = test(
        "partial central rule evaluation cannot shadow complete named archives",
        inputs,
        [
            rexpr(query(2), 5, at="5m30s", cluster="east", model="q"),
            rexpr(query(2), 5, at="12m", cluster="east", model="q"),
            rexpr(
                query(2, history="aibrix_no_raw"),
                5,
                at="12m",
                cluster="east",
                model="q",
            ),
        ],
    )

    def gpu_state(pod, attrs, value="1+0x48", **identity):
        properties = dict(
            backend_namespace="models",
            backend_pod=pod,
            backend_uid=pod,
            instance="gw",
            job="monitor",
            **identity,
            **attrs,
        )
        return [
            stream("aibrix_gateway_backend_ready", value, **properties),
            stream("aibrix_gateway_backend_gpu_devices", value, **properties),
        ]

    late = " ".join(["_"] * 32 + ["1+0x16"])
    late_util = " ".join(["_"] * 32 + ["90+0x16"])
    late_inputs = archive_traffic + [
        stream(
            "aibrix:gateway_gpu_utilization:sum5m", constant(25), **decode, **archive_id
        ),
        stream(
            "aibrix:gateway_gpu_utilization:count5m",
            constant(50),
            **decode,
            **archive_id,
        ),
        stream(
            "aibrix_gateway_capacity_reporting",
            late,
            cluster="east",
            instance="gw",
            job="monitor",
            prometheus="main",
        ),
    ]
    for i in range(4):
        pod = f"decode-{i}"
        late_inputs += gpu_state(pod, decode, late, prometheus="main")
        late_inputs.append(
            stream(
                "DCGM_FI_DEV_GPU_UTIL",
                late_util,
                cluster="east",
                namespace="models",
                pod=pod,
                UUID=f"GPU-{i}",
            )
        )
    temporal_capacity = test(
        "a partial raw capacity window cannot replace full archived traffic capacity",
        late_inputs,
        [
            rexpr(query(4), 1, **east),
            rexpr(query(37), 50, **east),
            rexpr(query(38), 1, **east),
            rexpr(query(39), 0.5, **decode),
            rexpr(query(4, history="aibrix_no_raw"), 1, **east),
            rexpr(query(37, history="aibrix_no_raw"), 50, **east),
            rexpr(query(39, history="aibrix_no_raw"), 0.5, **decode),
        ],
    )

    graph_inputs = [reporting("gw")]
    graph_checks = []
    for cfg, rate in (("tp2", 10), ("tp4", 30)):
        attrs = dict(east, serving_config=cfg, deployment_mode="aggregated")
        graph_inputs.extend(gpu_state(cfg, attrs))
        native = {
            "cluster": "east",
            "instance": cfg,
            "namespace": "models",
            "pod": cfg,
            "model_name": "q",
        }
        graph_inputs.extend(
            [
                stream("vllm:num_requests_running", constant(6), **native),
                stream("vllm:generation_tokens_total", f"0+{rate * 15}x48", **native),
            ]
        )
        graph_checks.append(
            rexpr(
                query(18, serving_config=cfg),
                rate,
                **attrs,
                concurrency_bucket="5-8",
                bucket_order="2",
                replica_load=f"2 / 5-8 / east /  /  / q / {cfg} / H100 / vllm / aggregated",
            )
        )
    graph_checks.append(rexpr(query(18, gpu_type="L4")))
    scoped_graph = test(
        "Graph 4 measures each configuration separately", graph_inputs, graph_checks
    )
    graph_native = {"cluster": "east", "instance": "decode:8000", "model_name": "q"}
    alignment = test(
        "Graph 4 excludes rates that straddle a concurrency bucket transition",
        [
            stream("vllm:num_requests_running", "6+0x39 0+0x8", **graph_native),
            stream("vllm:generation_tokens_total", "0+150x39 5850+0x8", **graph_native),
        ],
        [
            rexpr(
                f'({query(18)}) and on (concurrency_bucket) label_replace(vector(1), "concurrency_bucket", "<=4", "", ".*")'
            )
        ],
    )

    skew_inputs = [reporting("legacy"), reporting("modern")]
    for target, family, values in (
        ("legacy", "gateway_e2e_ms_bucket", (("1000", 0), ("150000", 0), ("+Inf", 1))),
        ("modern", "gateway_e2e_ms_bucket", (("1000", 0), ("150000", 9), ("+Inf", 9))),
        (
            "modern",
            "gateway_e2e_extended_ms_bucket",
            (("1000", 0), ("150000", 9), ("300000", 10), ("600000", 10), ("+Inf", 10)),
        ),
    ):
        skew_inputs.extend(
            stream(
                "aibrix_perf_" + family,
                f"0+0x39 {value}+0x8",
                instance=target,
                job="monitor",
                le=le,
                **east,
            )
            for le, value in values
        )
    skewed = test(
        "modern scrape skew cannot cancel an old gateway's overflow",
        skew_inputs,
        [rexpr(query(9, "B"), 150000, **east)],
    )

    agg_pool = dict(east, deployment_mode="aggregated")
    invalid_pool = dict(agg_pool, model="invalid-primary")
    ratio_inputs = [reporting("gw")]
    for pod, attrs, primary_name, primary, fallback_name, fallback in (
        (
            "ratio",
            agg_pool,
            "DCGM_FI_DEV_GPU_UTIL_RATIO",
            0.65,
            "DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO",
            0.35,
        ),
        (
            "fallback",
            invalid_pool,
            "DCGM_FI_DEV_GPU_UTIL",
            200,
            "DCGM_FI_PROF_GR_ENGINE_ACTIVE",
            0.5,
        ),
    ):
        ratio_inputs += gpu_state(pod, attrs)
        identity = {"cluster": "east", "namespace": "models", "pod": pod, "UUID": pod}
        ratio_inputs.extend(
            [
                stream(primary_name, constant(primary), **identity),
                stream(fallback_name, constant(fallback), **identity),
            ]
        )
    dcgm = test(
        "DCGM ratio families and valid fallback are supported",
        ratio_inputs,
        [
            many(query(39), [(agg_pool, 0.65), (invalid_pool, 0.5)]),
            many(
                query(23, "B"),
                [
                    ({"cluster": "east", "UUID": "ratio"}, 0.65),
                    ({"cluster": "east", "UUID": "fallback"}, 0.5),
                ],
            ),
        ],
    )

    shared = dict(agg_pool, gpu_type="nvidia-l4-shared")
    shared_inputs = [reporting("gw")]
    for pod in ("s1", "s2"):
        shared_inputs += gpu_state(pod, shared)
        shared_inputs.append(
            stream(
                "DCGM_FI_DEV_GPU_UTIL",
                constant(80),
                cluster="east",
                namespace="models",
                pod=pod,
                UUID="same",
            )
        )
    shared_inputs.extend(
        [
            completed(30, "gw", "monitor", shared),
            stream(
                "aibrix_perf_tokens_total",
                "0+300x48",
                instance="gw",
                job="monitor",
                token_type="output",
                **shared,
            ),
        ]
    )
    shared_gpu = test(
        "shared GPU slots do not produce a physical per-GPU efficiency",
        shared_inputs,
        [
            rexpr(query(3), 2, **shared),
            rexpr(query(37)),
            rexpr(query(38)),
            rexpr(query(39)),
            rexpr(query(40)),
        ],
    )

    ambiguous = dict(agg_pool, serving_config="unattributed", gpu_type="unknown")
    tokens = [
        reporting("gw"),
        *gpu_state("bare", ambiguous),
        stream(
            "aibrix_perf_requests_completed_total",
            "0+30x48",
            instance="gw",
            job="monitor",
            status="success",
            route_state="unrouted",
            **ambiguous,
        ),
        stream(
            "aibrix_perf_tokens_total",
            "0+300x48",
            instance="gw",
            job="monitor",
            token_type="output",
            **ambiguous,
        ),
    ]
    unrouted = test(
        "unattributed unrouted tokens cannot use a matching backend GPU denominator",
        tokens,
        [rexpr(query(37)), rexpr(query(38))],
    )
    routed = test(
        "routed output counter disambiguates an unattributed pool",
        tokens
        + [
            stream(
                "aibrix_perf_routed_output_tokens_total",
                "0+75x48",
                instance="gw",
                job="monitor",
                **ambiguous,
            )
        ],
        [rexpr(query(37), 5, **ambiguous)],
    )

    prefill = dict(east, deployment_mode="prefill")
    native = {
        "cluster": "east",
        "namespace": "models",
        "pod": "vllm-prefill",
        "instance": "vllm-prefill",
        "model_name": "q",
    }
    completion_reason = test(
        "vLLM prefill QPS excludes abort and error terminal reasons",
        [
            reporting("gw"),
            *gpu_state("vllm-prefill", prefill),
            *(
                stream(
                    "vllm:request_success_total",
                    f"0+{n * 15}x48",
                    finished_reason=reason,
                    **native,
                )
                for reason, n in (
                    ("stop", 1),
                    ("length", 1),
                    ("error", 3),
                    ("abort", 7),
                )
            ),
        ],
        [rexpr(query(38, "B"), 2, **prefill)],
    )

    sg_prefill = dict(prefill, engine="sglang")
    sg_decode = dict(decode, engine="sglang")
    sglang_inputs = [reporting("gw")]
    for pod, attrs, role, rate in (
        ("sg-p", sg_prefill, "prefill", 10),
        ("sg-d", sg_decode, "decode", 20),
    ):
        sglang_inputs += gpu_state(pod, attrs)
        native = {
            "cluster": "east",
            "namespace": "models",
            "pod": pod,
            "instance": pod,
            "model_name": "q",
            "engine_type": role,
        }
        mode = "prefill_compute" if role == "prefill" else "decode"
        sglang_inputs.append(
            stream(
                "sglang:realtime_tokens_total",
                f"0+{rate * 15}x48",
                dp_rank="0",
                tp_rank="0",
                mode=mode,
                **native,
            )
        )
        # A second TP rank is another observation of the same DP pool.
        sglang_inputs.append(
            stream(
                "sglang:realtime_tokens_total",
                f"0+{rate * 15}x48",
                dp_rank="0",
                tp_rank="1",
                mode=mode,
                **native,
            )
        )
        sglang_inputs.extend(
            stream(
                "sglang:queue_time_seconds_bucket",
                f"0+{n}x48",
                dp_rank="0",
                tp_rank="0",
                le=le,
                **native,
            )
            for le, n in (("0.01", 10), ("0.02", 20), ("+Inf", 20))
        )
        for dp, running, waiting, usage, capacity in (
            ("0", 3, 1, 0.5, 100),
            ("1", 4, 2, 0.25, 300),
        ):
            sglang_inputs.extend(
                stream(
                    "sglang:" + metric,
                    constant(value),
                    dp_rank=dp,
                    tp_rank="0",
                    **native,
                )
                for metric, value in (
                    ("num_running_reqs", running),
                    ("num_queue_reqs", waiting),
                    ("token_usage", usage),
                    ("max_total_num_tokens", capacity),
                )
            )
    sglang = test(
        "SGLang P/D throughput, queue, rank-aware state and replica ratio",
        sglang_inputs,
        [
            rexpr(query(41), 10, **sg_prefill),
            rexpr(query(41, "B"), 20, **sg_decode),
            many(query(42, "B"), [(sg_prefill, 19), (sg_decode, 19)]),
            rexpr(query(37, "B"), 10, **sg_prefill),
            many(query(43), [(sg_prefill, 7), (sg_decode, 7)]),
            many(query(44), [(sg_prefill, 3), (sg_decode, 3)]),
            many(query(45), [(sg_prefill, 0.3125), (sg_decode, 0.3125)]),
            rexpr(query(46), 1, cluster="east", model="q", engine="sglang"),
            rexpr(query(38, "B")),
        ],
    )

    return [
        mixed,
        stopped,
        archived_discovery,
        regional_archives,
        geographical_sources,
        complete_ha,
        central_outage,
        temporal_capacity,
        scoped_graph,
        alignment,
        skewed,
        dcgm,
        shared_gpu,
        unrouted,
        routed,
        completion_reason,
        sglang,
    ]


cases.extend(final_review_regressions())


def final_source_regressions():
    route = dict(east, status="success", lora_adapter="")
    decode = dict(east, deployment_mode="decode")
    agg_pool = dict(east, deployment_mode="aggregated")
    legacy = "aibrix:perf_requests_completed:rate5m"
    modern = "aibrix:perf_requests_completed_by_route:rate5m"
    mixed = test(
        "legacy archive and modern archive together cover a partially raw upgrade",
        [
            stream(legacy, constant(10), prometheus="edge", **route),
            stream(legacy, constant(20), prometheus="core", **route),
            stream(
                modern, constant(20), prometheus="core", route_state="routed", **route
            ),
            stream(
                "aibrix_gateway_capacity_reporting",
                constant(1),
                cluster="east",
                instance="edge",
                job="monitor",
                prometheus="edge",
            ),
            stream(
                "aibrix_perf_requests_completed_total",
                "0+150x48",
                instance="edge",
                job="monitor",
                prometheus="edge",
                route_state="routed",
                **route,
            ),
        ],
        [
            rexpr(query(2, "B"), 30, cluster="east", model="q", status="success"),
            rexpr(
                query(2, "B", history="aibrix_no_raw"),
                30,
                cluster="east",
                model="q",
                status="success",
            ),
        ],
    )
    stale_archive = test(
        "a stopped central rate and its old source marker cannot mask current named archives",
        [
            stream(
                "aibrix:perf_requests_arrived:rate5m",
                "2+0x32",
                cluster="east",
                model="q",
            ),
            *(
                stream(
                    "aibrix:perf_requests_arrived:source5m",
                    "1+0x32",
                    cluster="east",
                    model="q",
                    observed_prometheus=source,
                )
                for source in ("edge", "core")
            ),
            *(
                stream(
                    "aibrix:perf_requests_arrived:rate5m",
                    constant(rate),
                    cluster="east",
                    model="q",
                    prometheus=source,
                )
                for source, rate in (("edge", 30), ("core", 40))
            ),
        ],
        [rexpr(query(2, history="aibrix_no_raw"), 70, cluster="east", model="q")],
    )
    capacity_inputs = []
    for source in ("edge", "core"):
        capacity_inputs.extend(
            [
                stream(
                    modern,
                    constant(2),
                    prometheus=source,
                    route_state="routed",
                    **route,
                ),
                stream(
                    "aibrix:perf_tokens:rate5m",
                    constant(100),
                    prometheus=source,
                    token_type="output",
                    **east,
                ),
            ]
        )
    for replica, count, anchor in (("partial", 1, constant(1)), ("full", 2, "1+0x38")):
        capacity_inputs.extend(
            [
                stream(
                    "aibrix:gateway_capacity_reporting:present",
                    anchor,
                    cluster="east",
                    prometheus_replica=replica,
                ),
                stream(
                    "aibrix:gateway_ready_replicas:avg5m",
                    constant(count),
                    prometheus_replica=replica,
                    **decode,
                ),
                stream(
                    "aibrix:gateway_ready_gpu_devices:avg5m",
                    constant(count),
                    prometheus_replica=replica,
                    **decode,
                ),
                stream(
                    "aibrix:gateway_gpu_utilization:sum5m",
                    constant(90 if replica == "partial" else 50),
                    prometheus_replica=replica,
                    **decode,
                ),
                stream(
                    "aibrix:gateway_gpu_utilization:count5m",
                    constant(100),
                    prometheus_replica=replica,
                    **decode,
                ),
            ]
        )
        for source in ("edge", "core"):
            capacity_inputs.append(
                stream(
                    "aibrix:gateway_capacity_source:present5m",
                    constant(0 if replica == "partial" and source == "core" else 1),
                    prometheus_replica=replica,
                    observed_prometheus=source,
                    **decode,
                )
            )
    ha_capacity = test(
        "capacity and utilization use the same complete central HA replica",
        capacity_inputs,
        [
            rexpr(query(4, history="aibrix_no_raw"), 2, **east),
            rexpr(query(37, history="aibrix_no_raw"), 100, **east),
            rexpr(query(38, history="aibrix_no_raw"), 2, **east),
            rexpr(query(39, history="aibrix_no_raw"), 0.5, **decode),
        ],
    )

    readiness_inputs = []
    for job, ready, ticks in (
        ("monitor", "1+0x32", "1+0x32"),
        ("annotation", "1+0x32 0+0x15", constant(1)),
    ):
        target = {
            "cluster": "east",
            "instance": "same",
            "job": job,
            "prometheus": "main",
        }
        backend = {
            **agg_pool,
            **target,
            "backend_namespace": "models",
            "backend_pod": "p",
            "backend_uid": "p",
        }
        readiness_inputs.extend(
            [
                stream("aibrix_gateway_capacity_reporting", ticks, **target),
                stream("aibrix_gateway_backend_ready", ready, **backend),
                stream("aibrix_gateway_backend_gpu_devices", ticks, **backend),
            ]
        )
    readiness = test(
        "stopped old readiness scrape cannot override an active NotReady observation",
        readiness_inputs,
        [rexpr(query(3), 0, **agg_pool), rexpr(query(40), 0, **agg_pool)],
    )

    graph_inputs = []
    for source, rate in (("edge", 10), ("core", 30)):
        graph_inputs.extend(
            [
                stream(
                    "aibrix_gateway_capacity_reporting",
                    constant(1),
                    cluster="east",
                    instance=source,
                    job="monitor",
                    prometheus=source,
                ),
                state(source, constant(1), source, prometheus=source, **agg_pool),
                stream(
                    "vllm:num_requests_running",
                    constant(6),
                    cluster="east",
                    instance=source,
                    namespace="models",
                    pod=source,
                    model_name="q",
                    prometheus=source,
                ),
                stream(
                    "vllm:generation_tokens_total",
                    f"0+{rate * 15}x48",
                    cluster="east",
                    instance=source,
                    namespace="models",
                    pod=source,
                    model_name="q",
                    prometheus=source,
                ),
            ]
        )
    graph_inputs.extend(
        [
            stream(
                "aibrix:perf_concurrency_engine_throughput_sum:avg5m",
                constant(200),
                prometheus="edge",
                concurrency_bucket="5-8",
                **agg_pool,
            ),
            stream(
                "aibrix:perf_concurrency_engine_throughput_count:avg5m",
                constant(20),
                prometheus="edge",
                concurrency_bucket="5-8",
                **agg_pool,
            ),
        ]
    )
    curve_labels = dict(
        agg_pool,
        bucket_order="2",
        concurrency_bucket="5-8",
        replica_load="2 / 5-8 / east /  /  / q / d / H100 / vllm / aggregated",
    )
    graph = test(
        "Graph 4 cannot use a partial source-local archive instead of complete raw data",
        graph_inputs,
        [rexpr(query(18), 20, **curve_labels)],
    )
    archive_federation_cases.append(
        test(
            "recording-only curve keeps the available named archive",
            graph_inputs,
            [rexpr(query(18, history="aibrix_no_raw"), 10, **curve_labels)],
        )
    )

    return [mixed, stale_archive, ha_capacity, readiness, graph]


cases.extend(final_source_regressions())


def scope_edge_regressions():
    agg_pool = dict(east, deployment_mode="aggregated")
    inputs = []
    for source, rate in (("edge", 10), ("core", 30)):
        inputs.extend(
            [
                stream(
                    "aibrix_gateway_capacity_reporting",
                    constant(1),
                    cluster="east",
                    instance=source,
                    job="monitor",
                    prometheus=source,
                ),
                state(source, constant(1), source, prometheus=source, **agg_pool),
                stream(
                    "vllm:num_requests_running",
                    constant(6),
                    cluster="east",
                    instance=source,
                    namespace="models",
                    pod=source,
                    model_name="q",
                    prometheus=source,
                ),
                stream(
                    "vllm:generation_tokens_total",
                    f"0+{rate * 15}x48",
                    cluster="east",
                    instance=source,
                    namespace="models",
                    pod=source,
                    model_name="q",
                    prometheus=source,
                ),
            ]
        )
    curve_labels = dict(agg_pool, concurrency_bucket="5-8")
    curve_result = dict(
        curve_labels,
        bucket_order="2",
        replica_load="2 / 5-8 / east /  /  / q / d / H100 / vllm / aggregated",
    )
    curve_archives = []
    for part, value in (("sum", 200), ("count", 20)):
        curve_archives.extend(
            [
                stream(
                    f"aibrix:perf_concurrency_engine_throughput_{part}:avg5m",
                    constant(value),
                    prometheus_replica="partial",
                    **curve_labels,
                ),
                stream(
                    f"aibrix:perf_concurrency_engine_throughput_{part}:source5m",
                    constant(1),
                    observed_prometheus="edge",
                    prometheus_replica="partial",
                    **curve_labels,
                ),
            ]
        )
    curve_center = test(
        "central curve marker must cover every raw bucket origin",
        inputs + curve_archives,
        [rexpr(query(18), 20, **curve_result)],
    )
    curve_incomplete = test(
        "missing curve operand from a known recording installation leaves a gap",
        [
            stream(
                "aibrix:perf_concurrency_engine_throughput_sum:avg5m",
                constant(200),
                prometheus="edge",
                **curve_labels,
            ),
            stream(
                "aibrix:perf_concurrency_engine_throughput_count:avg5m",
                constant(20),
                prometheus="edge",
                **curve_labels,
            ),
            stream(
                "aibrix:perf_concurrency_engine_throughput_count:avg5m",
                constant(20),
                prometheus="core",
                **curve_labels,
            ),
        ],
        [rexpr(query(18, history="aibrix_no_raw"))],
    )

    current = {
        "cluster": "east",
        "instance": "same",
        "job": "annotation",
        "prometheus": "main",
    }
    old = dict(current, job="monitor")
    backend = dict(
        agg_pool, backend_namespace="models", backend_pod="p", backend_uid="p"
    )
    old_snapshot = [
        stream("aibrix_gateway_capacity_reporting", "1+0x38", **old),
        stream("aibrix_gateway_backend_ready", "1+0x38", **dict(backend, **old)),
        stream("aibrix_gateway_backend_gpu_devices", "2+0x38", **dict(backend, **old)),
        stream("aibrix_gateway_capacity_reporting", constant(1), **current),
    ]
    deleted = test(
        "new gateway snapshot with an empty Pod set supersedes an older scrape",
        old_snapshot,
        [rexpr(query(3)), rexpr(query(40))],
    )
    unknown_gpu = test(
        "a fresh ready backend without allocation cannot borrow an old GPU snapshot",
        old_snapshot
        + [
            stream(
                "aibrix_gateway_backend_ready", constant(1), **dict(backend, **current)
            )
        ],
        [rexpr(query(3), 1, **agg_pool), rexpr(query(40))],
    )

    pair_inputs, zero_inputs = [], []
    for installation, val, covered in (("edge", 10, 40), ("core", 30, 60)):
        target = {
            "cluster": "east",
            "instance": installation,
            "job": "monitor",
            "prometheus": installation,
        }
        reporter = stream("aibrix_gateway_capacity_reporting", constant(1), **target)
        pair_inputs.append(reporter)
        zero_inputs.append(reporter)
        attrs = dict(east, **target, token_type="input")
        pair_inputs.extend(
            [
                stream(
                    "aibrix_perf_request_usage_tokens_sum", f"0+{val * 15}x48", **attrs
                ),
                stream("aibrix_perf_request_usage_tokens_count", "0+15x48", **attrs),
            ]
        )
        for token_type, rate in (("input", 100), ("input_with_cache_metrics", covered)):
            zero_inputs.append(
                stream(
                    "aibrix_perf_tokens_total",
                    f"0+{rate * 15}x48",
                    **dict(east, **target, token_type=token_type, lora_adapter=""),
                )
            )
    token_attrs = dict(east, token_type="input", prometheus_replica="partial")
    for metric, value in (("token_usage_sum", 10), ("token_usage_count", 1)):
        pair_inputs.extend(
            [
                stream(f"aibrix:perf_{metric}:rate5m", constant(value), **token_attrs),
                stream(
                    f"aibrix:perf_{metric}:source5m",
                    constant(1),
                    observed_prometheus="edge",
                    **token_attrs,
                ),
            ]
        )
    central_mean = test(
        "paired usage archives must cover the raw numerator and denominator origins",
        pair_inputs,
        [rexpr(query(20), 20, cluster="east", model="q", serving_config="d")],
    )
    for token_type, value in (("input", 200), ("input_with_cache_metrics", 40)):
        attrs = dict(
            east, token_type=token_type, lora_adapter="", prometheus_replica="partial"
        )
        zero_inputs.append(
            stream("aibrix:perf_tokens:rate5m", constant(value), **attrs)
        )
        zero_inputs.append(
            stream(
                "aibrix:perf_tokens:source5m",
                constant(1),
                observed_prometheus="edge",
                **attrs,
            )
        )
        if token_type == "input":
            zero_inputs.append(
                stream(
                    "aibrix:perf_tokens:source5m",
                    constant(1),
                    observed_prometheus="core",
                    **attrs,
                )
            )
    optional = test(
        "zero-fill does not hide a known raw numerator source",
        zero_inputs,
        [rexpr(query(22), 0.5, cluster="east", model="q", serving_config="d")],
    )

    base = dict(east, status="error", lora_adapter="")
    route_inputs = [
        stream(
            "aibrix_gateway_capacity_reporting",
            constant(1),
            cluster="east",
            instance="gw",
            job="monitor",
            prometheus="edge",
        )
    ]
    for route_state, value in (("routed", 5), ("unrouted", 7)):
        route_inputs.append(
            stream(
                "aibrix_perf_requests_completed_total",
                f"0+{value * 15}x48",
                instance="gw",
                job="monitor",
                prometheus="edge",
                route_state=route_state,
                **base,
            )
        )
        route_inputs.append(
            stream(
                "aibrix:perf_requests_completed_by_route:source5m",
                constant(1 if route_state == "routed" else 0),
                prometheus_replica="partial",
                observed_prometheus="edge",
                route_state=route_state,
                **base,
            )
        )
    route_inputs.append(
        stream(
            "aibrix:perf_requests_completed_by_route:rate5m",
            constant(5),
            prometheus_replica="partial",
            route_state="routed",
            **base,
        )
    )
    route_coverage = test(
        "an incomplete route-state marker cannot be hidden by another positive state",
        route_inputs,
        [rexpr(query(2, "B"), 12, cluster="east", model="q", status="error")],
    )

    return [
        curve_center,
        curve_incomplete,
        deleted,
        unknown_gpu,
        central_mean,
        optional,
        route_coverage,
    ]


cases.extend(scope_edge_regressions())

step_variable = next(v for v in d["templating"]["list"] if v["name"] == "phase0_step")
cases.append(
    test(
        "the dashboard selects a valid raw stitching interval for every window",
        [],
        [
            rexpr(
                interpolate(step_variable["definition"], {"window": window})
                .removeprefix("query_result(")
                .removesuffix(")"),
                1,
                window=window,
                step="15s" if window in ("1m", "5m") else "1m",
            )
            for window in ("1m", "5m", "15m", "1h", "6h", "1d")
        ],
    )
)


def check_retention_routing(promtool, manifest):
    config = ROOT / "observability/phase0/remote-write.example.yaml"
    subprocess.run([promtool, "check", "config", config], check=True)
    destinations = re.findall(r"regex: '([^']+)'", config.read_text())
    assert len(destinations) == 5
    for line in manifest:
        if not line.strip().startswith("- record: "):
            continue
        metric = line.strip().removeprefix("- record: ")
        if (
            metric.startswith(
                (
                    "aibrix:gateway_counter_",
                    "aibrix:gateway_telemetry_scrape:",
                    "aibrix:engine_counter_",
                    "aibrix:engine_telemetry_scrape:",
                )
            )
            or metric == "aibrix:gateway_backend_ready:unique"
        ):
            assert not any(re.fullmatch(pattern, metric) for pattern in destinations), (
                metric
            )
            continue
        assert (
            sum(bool(re.fullmatch(pattern, metric)) for pattern in destinations) == 1
        ), metric


def main():
    parser = argparse.ArgumentParser(
        description="Exercise the Phase 0 Grafana PromQL against real Prometheus evaluation"
    )
    parser.add_argument(
        "--promtool", default="promtool", help="path to the Prometheus promtool binary"
    )
    args = parser.parse_args()

    rule_file = ROOT / "observability/monitor/prometheus_rules_phase0.yaml"
    # The Kubernetes manifest `spec` is the Prometheus rule file, indented two spaces.
    manifest = rule_file.read_text().splitlines()
    check_retention_routing(args.promtool, manifest)
    groups = manifest.index("  groups:")
    with tempfile.TemporaryDirectory(prefix="aibrix-phase0-") as tmp:
        tmp = Path(tmp)
        rules = tmp / "rules.yml"
        rules.write_text(
            "\n".join(line.removeprefix("  ") for line in manifest[groups:]) + "\n"
        )
        subprocess.run([args.promtool, "check", "rules", rules], check=True)

        for use_rules in (False, True):
            suite = tmp / "dashboard.test.yml"
            suite.write_text(
                json.dumps(
                    {
                        "evaluation_interval": "30s",
                        "rule_files": [str(rules)] if use_rules else [],
                        "tests": cases
                        if use_rules
                        else cases + archive_federation_cases,
                    }
                )
            )
            mode = "with recording rules" if use_rules else "with raw data"
            print(f"Phase 0 dashboard, {mode}", flush=True)
            subprocess.run([args.promtool, "test", "rules", suite], check=True)


if __name__ == "__main__":
    main()
