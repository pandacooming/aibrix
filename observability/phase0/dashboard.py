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
import copy
import json
import re
from pathlib import Path

from phase0_queries import (
    agg,
    average_gpu_capacity,
    bucketed_throughput,
    capacity_reporting,
    capacity_window_reporting,
    choose_scrape,
    cluster,
    compatible_base_buckets,
    compatible_name,
    counter,
    curve_sample,
    dcgm_utilization,
    dims,
    endpoint,
    field,
    fresh_reporting,
    gateway_choice,
    gateway_gauge,
    gpu_utilization,
    incomplete_routed_output,
    match,
    names,
    native_gauge,
    native_series,
    native_state_metrics,
    normal_bucket,
    pd_counter,
    pool,
    prometheus_source,
    ratio,
    ready_capacity,
    rec,
    records,
    scope,
    scrape,
    scrape_window_samples,
    select,
    skewed_tail,
    source_name,
    tail_metrics,
    tail_name,
    unique_gpu_capacity,
)

path = (
    Path(__file__).resolve().parents[1]
    / "grafana/AIBrix_Phase0_Performance_Baseline_Dashboard.json"
)
dash = json.loads(Path(__file__).with_name("dashboard-template.json").read_text())
panels = {panel["id"]: panel for panel in dash["panels"]}
macro = lambda text: "$" + "{" + text + "}"
raw = macro("history:raw")
window = "$window"
resolution = macro("window")
mode = 'deployment_mode=~"' + macro("deployment_mode:raw") + '"'
source = 'source=~"$source"'
clusters = tuple(f'{label}=~"${label}"' for label in cluster)
model = clusters + ('model=~"$model"',)
hardware = model + (
    'serving_config=~"$serving_config"',
    'gpu_type=~"$gpu_type"',
    'engine=~"$engine"',
)
routed_scope = hardware + (mode,)
engine_scope = clusters + ('model_name=~"$model"',)
serving = cluster + ["model", "serving_config"]
geography_legend = " / ".join("{{" + label + "}}" for label in cluster)
legend = geography_legend + " / {{model}} / {{serving_config}}"
metrics_legend = legend + " / {{gpu_type}} / {{engine}} / {{deployment_mode}}"
base_target = copy.deepcopy(panels[2]["targets"][0])


def set_targets(panel, items, *, instant=False, format=None):
    targets = []
    for i, (expr, label) in enumerate(items):
        t = copy.deepcopy(base_target)
        t.update(
            expr=expr, legendFormat=label, refId=chr(ord("A") + i), range=not instant
        )
        if instant:
            t["instant"] = True
        if format:
            t["format"] = format
        targets.append(t)
    panels[panel]["targets"] = targets


def append_charts(before, charts):
    """Insert paired charts into the existing dashboard section."""
    y = (
        panels[before]["gridPos"]["y"]
        if before is not None
        else max(p["gridPos"]["y"] + p["gridPos"]["h"] for p in panels.values())
    )
    rows = (len(charts) + 1) // 2
    insert = next(
        (i for i, p in enumerate(dash["panels"]) if p["id"] == before),
        len(dash["panels"]),
    )
    for other in panels.values():
        if other["gridPos"]["y"] >= y:
            other["gridPos"]["y"] += rows * 8
    for i, (panel, title, description, unit) in enumerate(charts):
        chart = copy.deepcopy(panels[20])
        width = 24 if i == len(charts) - 1 and i % 2 == 0 else 12
        chart.update(
            id=panel,
            title=title,
            description=description,
            gridPos={"x": 12 * (i % 2), "y": y + 8 * (i // 2), "w": width, "h": 8},
        )
        chart["fieldConfig"]["defaults"]["unit"] = unit
        panels[panel] = chart
        dash["panels"].insert(insert + i, chart)


def live(metric, labels, filters, duration=window, offset="", *, per_target=False):
    return counter(
        metric,
        labels,
        duration,
        filters,
        prefix=raw,
        offset=offset,
        per_target=per_target,
    )


def labeled(filters):
    return (*filters, 'cluster!=""')


def raw_cohort(name, labels, filters, duration, offset, *, metric=None):
    metric = metric or records[name][0]
    raw_series = select(raw + "_perf_" + metric, filters)
    samples = f"count_over_time({raw_series}[{duration}]{offset}) >= 2"
    choice = gateway_choice(
        duration, scope(filters, cluster), prefix=raw, offset=offset
    )
    return agg("group", labels, match("and", scrape, samples, choice))


def suppress_clusterless(archive, cohort, labeled_input):
    # Dropping cluster from the right-hand vector matches only clusterless
    # archives with an equivalent labeled cohort.
    return match(
        "unless",
        cluster + cohort,
        archive,
        agg("group", cluster[1:] + cohort, labeled_input),
    )


archive_group = cluster + ["prometheus"]
replica_labels = prometheus_source[1:]
archive_source = cluster + prometheus_source


def archive_series(name, filters, offset=""):
    series = select(name, filters) + offset
    delay = offset.removeprefix(" offset ") or "0"
    if resolution in name:
        age = f"(60 + 300 * ({resolution} >= bool 1h))"
    else:
        age = "360" if name.endswith(("1h", "1d")) else "60"
    stale = f"timestamp({series}) < time() - {delay} - {age}"
    return f"({series} unless ignoring (__name__) ({stale}))"


def observation_groups(record_names, cohort, filters, offset=""):
    samples = " or ".join(
        archive_series(name, filters, offset) for name in record_names
    )
    return agg("group", archive_group + cohort, samples)


def scope_record(name):
    matched = re.fullmatch(r"aibrix:perf_(.+):(?:extended_)?(?:rate|avg)(.+)", name)
    if matched:
        metric, win = matched.groups()
        if metric == "requests_completed":
            metric = "requests_completed_by_route"
        return source_name(metric, win)
    return None


def central_coverage(
    record_names, cohort, filters, offset="", *, include_origins=False
):
    keys = cluster + cohort
    markers = tuple(
        dict.fromkeys(scope_record(name) for name in record_names if scope_record(name))
    )
    if not markers:
        return (None, None, None) if include_origins else (None, None)
    requested = tuple(
        f
        for f in filters
        if re.match(r"\w+", f)[0] not in ("le", *prometheus_source, "__tenant_id__")
    )
    series = " or ".join(
        archive_series(
            name, (*requested, 'prometheus=""', 'observed_prometheus!=""'), offset
        )
        for name in markers
    )
    renamed = (
        f'label_replace(({series}), "prometheus", "$1", "observed_prometheus", "(.+)")'
    )
    covered = f"({agg('min', archive_source + cohort, renamed)}) > 0"
    marked = agg("group", keys + replica_labels, renamed)
    if include_origins:
        return covered, marked, agg("group", archive_source + cohort, renamed)
    return covered, marked


def valid_central_sources(record_names, cohort, filters, offset="", *, raw_groups=None):
    keys = cluster + cohort
    central_filters = (*filters, 'prometheus=""')
    central = agg(
        "group",
        archive_source + cohort,
        " or ".join(
            archive_series(name, central_filters, offset) for name in record_names
        ),
    )
    covered, marked = central_coverage(record_names, cohort, filters, offset)
    if covered is None:
        return central
    known = observation_groups(
        record_names, cohort, (*filters, 'prometheus!=""'), offset
    )
    if raw_groups is not None:
        known = f"({known} or {raw_groups})"
    expected = agg("count", keys, agg("group", archive_group + cohort, known))
    matched = agg(
        "count",
        keys + replica_labels,
        match("and", archive_group + cohort, covered, known),
    )
    complete = f"({matched}) == on ({names(keys)}) group_left () ({expected})"
    # Older central archives without source markers retain their documented
    # cluster-wide meaning. If markers exist, evaluate each HA replica's
    # own scope before selecting it.
    marked_group = agg("group", keys, marked)
    checked = match("and", keys, marked_group, expected)
    unchecked = match("unless", keys, central, checked)
    valid = match("and", keys + replica_labels, central, complete)
    return f"({valid} or {unchecked})"


def valid_central(record_names, cohort, filters, offset="", *, raw_groups=None):
    return agg(
        "group",
        cluster + cohort,
        valid_central_sources(
            record_names, cohort, filters, offset, raw_groups=raw_groups
        ),
    )


def complete_mode(
    recorded,
    current,
    cohort,
    stored_groups,
    raw_groups,
    central,
    *,
    observed=None,
    invalid=None,
):
    """Select a mode covering every known group in the observation cohort."""
    keys = cluster + cohort
    group_keys = archive_group + cohort
    observed = observed or stored_groups
    expected = f"({raw_groups} or {observed})"
    raw_only = agg("group", keys, match("unless", group_keys, expected, stored_groups))
    stored_only = agg("group", keys, match("unless", group_keys, observed, raw_groups))
    incomplete = match("unless", keys, raw_only, central)
    if invalid is not None:
        incomplete = f"({incomplete} or {invalid})"
    saved = match("unless", keys, recorded, incomplete)
    live = match("unless", keys, current, stored_only)
    return match("or", keys, saved, live)


def archive_timestamps(filters, offset, resolved):
    anchor_filters = scope(filters, cluster)
    anchors = (
        "aibrix:gateway_capacity_reporting:present",
        "aibrix:gateway_capacity_reporting:present" + resolved,
        "aibrix:gateway_ready_replicas:max",
        "aibrix:gateway_ready_replicas:avg" + resolved,
        rec("requests_arrived", resolved),
    )
    timestamps = [
        agg(
            "max",
            archive_source,
            f"timestamp({select(anchor, anchor_filters)}{offset})",
        )
        for anchor in anchors
    ]
    # Keep histogram buckets, sums and counts on one recording replica.
    # Older archives may only have the capacity or arrival rollup.
    return f" or on ({names(archive_group)}) ".join(timestamps)


def stored_samples(
    name,
    filters,
    offset="",
    resolved=resolution,
    merge="sum",
    *,
    cohort,
    per_group=False,
    raw_groups=None,
):
    keys = cluster + cohort
    group_keys = archive_group + cohort
    source_keys = archive_source + cohort

    def observations(extra):
        return archive_series(name, (*filters, *extra), offset)

    def availability(extra):
        return agg("group", source_keys, observations(extra))

    elected, _ = archive_election(
        cohort,
        filters,
        offset,
        resolved,
        availability,
        observations,
        record_names=(name,),
        raw_groups=raw_groups,
    )
    unique = agg(
        "max", group_keys, match("and", source_keys, observations(()), elected)
    )
    if per_group:
        return unique
    if merge == "single":
        return f"({agg('max', keys, unique)} and ({agg('count', keys, unique)} == 1))"
    return agg(merge, keys, unique)


def archive_election(
    cohort,
    filters,
    offset,
    resolved,
    availability,
    observations,
    *,
    record_names=(),
    raw_groups=None,
):
    keys = cluster + cohort
    central = availability(('prometheus=""',))
    if record_names and 'prometheus!=""' not in filters:
        valid = valid_central_sources(
            record_names, cohort, filters, offset, raw_groups=raw_groups
        )
        central = match("and", archive_source + cohort, central, valid)
    if 'prometheus!=""' in filters:
        eligible = availability(())
    elif 'prometheus=""' in filters:
        eligible = central
    else:
        eligible = f"({central} or {match('unless', keys, availability(('prometheus!=""',)), central)})"
    timestamps = archive_timestamps(filters, offset, resolved)
    sources = agg("group", archive_source, observations(()))
    freshness = f"({timestamps} or on ({names(archive_source)}) (0 * {sources}))"
    # Completeness takes precedence over the anchor timestamp. The latter
    # is expressed in Unix seconds, well below a completeness tier.
    scores = f"(1000000000000 * ({eligible})) + on ({names(archive_source)}) group_left () {freshness}"
    return f"topk by ({names(archive_group + cohort)}) (1, {scores})", central


def stored_histogram_reader(
    record_names, cohort, filters, offset, resolved, *, raw_groups=None
):
    source_keys = archive_source + cohort
    group_keys = archive_group + cohort

    def complete(name, extra=()):
        series = archive_series(name, (*filters, *extra), offset)
        # Normalize equivalent bucket spellings before checking that a
        # replica has every observed bound in its recording group.
        bounds = f'label_replace({series}, "bucket_bound", "$1", "le", "(.+)")'
        bounds = (
            f'label_replace({bounds}, "bucket_bound", "$1", "le", "([0-9]+)([.]0+)?")'
        )
        bounds = f'label_replace({bounds}, "bucket_bound", "$1", "le", "([0-9]+[.][0-9]*[1-9])0+")'
        observed = agg(
            "count", source_keys, agg("group", source_keys + ["bucket_bound"], bounds)
        )
        expected = agg(
            "count", group_keys, agg("group", group_keys + ["bucket_bound"], bounds)
        )
        all_bounds = (
            f"({observed}) == on ({names(group_keys)}) group_left () ({expected})"
        )
        total = archive_series(name, (*filters, *extra, 'le="+Inf"'), offset)
        return agg("group", source_keys, match("and", source_keys, all_bounds, total))

    def availability(extra):
        base = complete(record_names[0], extra)
        if len(record_names) == 1:
            return base
        extended = complete(record_names[1], extra)
        # If both families survive on one replica, prefer it. Otherwise
        # retain a complete legacy histogram before using extended-only data.
        legacy_score = f'label_replace(2 * {base}, "family", "base", "", ".*")'
        extended_score = f'label_replace({extended}, "family", "extended", "", ".*")'
        return agg("sum", source_keys, f"{legacy_score} or {extended_score}")

    def observations(extra):
        return " or ".join(
            archive_series(name, (*filters, *extra), offset) for name in record_names
        )

    elected, central = archive_election(
        cohort,
        filters,
        offset,
        resolved,
        availability,
        observations,
        record_names=record_names,
        raw_groups=raw_groups,
    )

    def eligible_samples(name, extra=()):
        samples = archive_series(name, (*filters, *extra), offset)
        if len(record_names) > 1:
            return match("and", source_keys, samples, complete(name))
        return samples

    def read(name, extra=()):
        if len(record_names) > 1 and name == record_names[0]:
            samples = compatible_base_buckets(
                lambda *f: eligible_samples(name, f),
                lambda *f: eligible_samples(record_names[1], f),
                source_keys,
                *extra,
            )
        else:
            samples = eligible_samples(name, extra)
        return agg(
            "sum",
            cluster + cohort + ["le"],
            match("and", source_keys, samples, elected),
        )

    return read, agg("group", group_keys, elected), central


def compatible_record(
    record_names,
    cohort,
    filters,
    offset,
    labeled_input,
    resolved=resolution,
    merge="sum",
    raw_groups=None,
):
    current = " or ".join(
        stored_samples(
            name, filters, offset, resolved, merge, cohort=cohort, raw_groups=raw_groups
        )
        for name in record_names
    )
    labeled_archive = " or ".join(
        archive_series(name, labeled(filters), offset) for name in record_names
    )
    return suppress_clusterless(
        f"({current})", cohort, f"{labeled_archive} or {labeled_input}"
    )


def recorded_rate(name, filters, duration, resolved, offset, *, raw_groups=None):
    labels = records[name][1]
    return compatible_record(
        (rec(name, resolved),),
        labels,
        filters,
        offset,
        raw_cohort(name, labels, labeled(filters), duration, offset),
        resolved,
        raw_groups=raw_groups,
    )


def simple_view(name, filters, duration, resolved, offset):
    cohort = records[name][1]
    family = (rec(name, resolved),)
    current_groups = raw_cohort(name, archive_group + cohort, filters, duration, offset)
    central = valid_central(family, cohort, filters, offset, raw_groups=current_groups)
    recording = recorded_rate(
        name, filters, duration, resolved, offset, raw_groups=current_groups
    )
    current = live(*records[name], filters, duration, offset)
    groups = eligible_groups(family, cohort, filters, offset, central)
    return complete_mode(recording, current, cohort, groups, current_groups, central)


def eligible_groups(family, cohort, filters, offset, central):
    keys = cluster + cohort
    named = observation_groups(family, cohort, (*filters, 'prometheus!=""'), offset)
    combined = observation_groups(family, cohort, (*filters, 'prometheus=""'), offset)
    return f"({named} or {match('and', keys, combined, central)})"


def completion_view(filters, duration, resolved, offset):
    name = "requests_completed_by_route"
    raw_metric, labels = records[name]
    cohort = labels[:-1]
    keys = cluster + cohort
    source_keys = archive_source + cohort
    group_keys = archive_group + cohort
    no_route_filter = tuple(f for f in filters if not f.startswith("route_state"))
    modern = rec(name, resolved)
    legacy = rec("requests_completed", resolved)
    family = (modern, legacy)
    raw_groups = raw_cohort(name, group_keys, filters, duration, offset)
    raw_all = raw_cohort(name, group_keys, no_route_filter, duration, offset)

    def read(metric, extra=()):
        return archive_series(metric, (*no_route_filter, *extra), offset)

    def observations(extra):
        return f"({read(modern, extra)} or {read(legacy, extra)})"

    def availability(extra):
        # Prefer route-aware data from the same installation, including
        # across HA replicas. A central compatibility aggregate can supply
        # total traffic; named modern data preserves known route state.
        new = agg(
            "count",
            source_keys,
            agg("group", source_keys + ["route_state"], read(modern, extra)),
        )
        old = agg("group", source_keys, read(legacy, extra))
        if filters != no_route_filter and 'prometheus=""' in extra:
            named_modern = agg("group", keys, read(modern, ('prometheus!=""',)))
            old = match("unless", keys, old, named_modern)
        return f"(2 * {new} or {old})"

    chosen, central = archive_election(
        cohort,
        no_route_filter,
        offset,
        resolved,
        availability,
        observations,
        record_names=family,
        raw_groups=raw_all,
    )
    new = archive_series(modern, filters, offset)
    old = archive_series(legacy, filters, offset)
    old = match("unless", source_keys, old, read(modern))
    # Elect once across both archive schemas, then sum independent
    # installations. A compatibility copy of a selected modern cohort is
    # suppressed even if the selected route-state filter excludes it.
    selected = match("and", source_keys, f"({new} or {old})", chosen)
    recorded = agg("sum", cluster + labels, selected)
    groups = agg("group", group_keys, selected)
    labeled_input = f"({archive_series(modern, labeled(no_route_filter), offset)} or {archive_series(legacy, labeled(filters), offset)} or {raw_cohort(name, cohort, labeled(no_route_filter), duration, offset)})"
    recorded = suppress_clusterless(recorded, cohort, labeled_input)
    current = live(raw_metric, labels, filters, duration, offset)
    return complete_mode(recorded, current, cohort, groups, raw_groups, central)


def bucket_view(name, filters, duration, resolved, offset):
    raw_metric, labels = records[name]
    stem = name.removesuffix("_bucket")
    cohort = [label for label in labels if label != "le"]
    recording = rec(name, resolved)
    labeled_buckets = (*labeled(filters), 'le="+Inf"')
    known_family = f"{select(recording, labeled_buckets) + offset} or {raw_cohort(name, cohort, labeled_buckets, duration, offset)}"
    current_groups = raw_cohort(
        name, archive_group + cohort, (*filters, 'le="+Inf"'), duration, offset
    )
    if stem in tail_metrics:
        extended_groups = raw_cohort(
            name,
            archive_group + cohort,
            (*filters, 'le="+Inf"'),
            duration,
            offset,
            metric=tail_name(stem) + "_bucket",
        )
        current_groups = f"({current_groups} or {extended_groups})"

        def legacy_raw(*f):
            return live(
                raw_metric, labels, (*filters, *f), duration, offset, per_target=True
            )

        def extended_raw(*f):
            return live(
                tail_name(stem) + "_bucket",
                labels,
                (*filters, *f),
                duration,
                offset,
                per_target=True,
            )

        raw_rate = normal_bucket(
            stem,
            lambda *f: compatible_base_buckets(
                legacy_raw, extended_raw, endpoint + cohort, *f
            ),
            extended_raw,
            invalid=agg(
                "group", pool, skewed_tail(legacy_raw, extended_raw, endpoint + cohort)
            ),
        )
        extended_record = compatible_name(stem, "extended", resolved)
        family = (recording, extended_record)
        read, groups, central = stored_histogram_reader(
            family, cohort, filters, offset, resolved, raw_groups=current_groups
        )

        def selected(*f):
            return read(recording, f)

        def extended(*f):
            return read(extended_record, f)

        buckets = normal_bucket(stem, selected, extended)
        known_family += f" or {select(extended_record, labeled_buckets) + offset}"
    else:
        family = (recording,)
        read, groups, central = stored_histogram_reader(
            family, cohort, filters, offset, resolved, raw_groups=current_groups
        )
        buckets = read(recording)
        raw_rate = live(raw_metric, labels, filters, duration, offset)
    return complete_mode(
        suppress_clusterless(buckets, cohort, known_family),
        raw_rate,
        cohort,
        groups,
        current_groups,
        central,
        observed=eligible_groups(family, cohort, filters, offset, central),
    )


def view(name, filters, duration=window, resolved=resolution, offset=""):
    if name == "requests_completed":
        return completion_view(filters, duration, resolved, offset)
    return simple_view(name, filters, duration, resolved, offset)


def pair_markers(
    numerator, numerator_filters, denominator, denominator_filters, cohort
):
    cov_n, mark_n = central_coverage((numerator,), cohort, numerator_filters)
    cov_d, mark_d = central_coverage((denominator,), cohort, denominator_filters)
    markers = [mark for mark in (mark_n, mark_d) if mark is not None]
    return cov_n, cov_d, ("(" + " or ".join(markers) + ")" if markers else None)


def source_gap(covered, known, schema, cohort):
    keys = cluster + cohort
    group_keys = archive_group + cohort
    replica_keys = keys + replica_labels
    expected = agg("count", keys, agg("group", group_keys, known))
    actual = agg("count", replica_keys, match("and", group_keys, covered, known))
    return f"(({actual}) or (0 * {schema})) < on ({names(keys)}) group_left () ({expected})"


def paired_archives(
    numerator_record,
    numerator_filters,
    denominator_record,
    denominator_filters,
    cohort,
    *,
    missing_is_zero=False,
    allowed_sources=None,
):
    keys = cluster + cohort
    source_keys = archive_source + cohort

    def archived_inputs(nf, df):
        n = archive_series(numerator_record, nf)
        d = archive_series(denominator_record, df)
        eligible = agg("group", source_keys, d)
        complete = match("and", source_keys, eligible, n)
        if missing_is_zero:
            eligible = f"(2 * {complete} or {eligible})"
        else:
            eligible = complete
        if allowed_sources is not None:
            eligible = match("and", source_keys, eligible, allowed_sources)
        return n, d, eligible

    stored_n, stored_d, _ = archived_inputs(numerator_filters, denominator_filters)

    def availability(extra):
        n, _, eligible = archived_inputs(
            (*numerator_filters, *extra), (*denominator_filters, *extra)
        )
        if 'prometheus=""' in extra and allowed_sources is None:
            cov_n, cov_d, schema = pair_markers(
                numerator_record,
                numerator_filters,
                denominator_record,
                denominator_filters,
                cohort,
            )
            known_n = observation_groups(
                (numerator_record,), cohort, (*numerator_filters, 'prometheus!=""')
            )
            known_d = observation_groups(
                (denominator_record,), cohort, (*denominator_filters, 'prometheus!=""')
            )
            if schema is not None:
                gaps = [
                    source_gap(covered, known, schema, cohort)
                    for covered, known in ((cov_n, known_n), (cov_d, known_d))
                    if covered is not None
                ]
                eligible = match(
                    "unless",
                    keys + replica_labels,
                    eligible,
                    "(" + " or ".join(gaps) + ")",
                )
            if missing_is_zero:
                # A denominator-only center can supply an explicit zero only
                # if another known installation has no numerator evidence.
                has_n = match("and", source_keys, eligible, n)
                eligible = f"({has_n} or {match('unless', keys, eligible, known_n)})"
        return eligible

    def observations(extra):
        return archive_series(denominator_record, (*denominator_filters, *extra))

    if allowed_sources is not None:
        chosen = capacity_replica_choice(
            availability(()), stored_d, denominator_filters
        )
        central = match("and", ["prometheus"], chosen, "vector(1)")
    else:
        chosen, central = archive_election(
            cohort,
            denominator_filters,
            "",
            resolution,
            availability,
            observations,
        )
    central = match("and", ["prometheus"], chosen, "vector(1)")
    record_n = agg("sum", keys, match("and", source_keys, stored_n, chosen))
    record_d = agg("sum", keys, match("and", source_keys, stored_d, chosen))
    if missing_is_zero:
        record_n = f"({record_n} or (0 * {record_d}))"
    _, _, known = archived_inputs(
        labeled(numerator_filters), labeled(denominator_filters)
    )
    return (
        record_n,
        record_d,
        known,
        agg("group", archive_group + cohort, chosen),
        central,
    )


def paired_scope(
    numerator,
    numerator_filters,
    denominator,
    denominator_filters,
    cohort,
    central,
    raw_n,
    raw_d,
):
    keys = cluster + cohort
    group_keys = archive_group + cohort
    cov_n, mark_n, orig_n = central_coverage(
        (numerator,), cohort, numerator_filters, include_origins=True
    )
    cov_d, mark_d, orig_d = central_coverage(
        (denominator,), cohort, denominator_filters, include_origins=True
    )
    known_n = observation_groups(
        (numerator,), cohort, (*numerator_filters, 'prometheus!=""')
    )
    known_d = observation_groups(
        (denominator,), cohort, (*denominator_filters, 'prometheus!=""')
    )
    markers = [m for m in (mark_n, mark_d) if m is not None]
    if not markers:
        return f"({known_n} or {known_d} or {agg('group', group_keys, central)})", None
    schema = "(" + " or ".join(markers) + ")"
    replica_keys = keys + replica_labels
    origins = "(" + " or ".join(o for o in (orig_n, orig_d) if o is not None) + ")"
    selected_origins = agg(
        "group", group_keys, match("and", replica_keys, origins, central)
    )
    old_center = agg(
        "group", group_keys, match("unless", replica_keys, central, schema)
    )
    # A scope-aware central archive identifies the actual named origins.
    # Use those for raw completeness even when the selected center itself
    # is rejected. Legacy center records retain their cluster-wide meaning.
    observed = f"({known_n} or {known_d} or {selected_origins} or {old_center})"
    if raw_n == raw_d and cov_n is not None and cov_d is not None:
        covered = match("and", archive_source + cohort, cov_n, cov_d)
        missing = source_gap(covered, raw_d, schema, cohort)
    else:
        gaps = [
            source_gap(covered, known, schema, cohort)
            for covered, known in ((cov_n, raw_n), (cov_d, raw_d))
            if covered is not None
        ]
        missing = "(" + " or ".join(gaps) + ")"
    invalid = agg("group", keys, match("and", replica_keys, missing, central))
    return observed, invalid


def paired_views(
    numerator,
    numerator_filters,
    denominator,
    denominator_filters,
    cohort,
    *,
    missing_is_zero=False,
    as_ratio=False,
):
    keys = cluster + cohort
    target_keys = endpoint + cohort
    raw_n = agg(
        "sum",
        target_keys,
        live(*records[numerator], numerator_filters, per_target=True),
    )
    raw_d = agg(
        "sum",
        target_keys,
        live(*records[denominator], denominator_filters, per_target=True),
    )
    if missing_is_zero:
        raw_n = f"({match('and', target_keys, raw_n, raw_d)} or (0 * {raw_d}))"
    else:
        raw_n, raw_d = (
            match("and", target_keys, raw_n, raw_d),
            match("and", target_keys, raw_d, raw_n),
        )
    raw_n, raw_d = agg("sum", keys, raw_n), agg("sum", keys, raw_d)

    group_keys = archive_group + cohort
    per_scrape = scrape + cohort
    available = raw_cohort(denominator, per_scrape, denominator_filters, window, "")
    if not missing_is_zero:
        available = match(
            "and",
            per_scrape,
            available,
            raw_cohort(numerator, per_scrape, numerator_filters, window, ""),
        )
    available = agg("group", group_keys, available)
    record_n, record_d, known, groups, central = paired_archives(
        rec(numerator, resolution),
        numerator_filters,
        rec(denominator, resolution),
        denominator_filters,
        cohort,
        missing_is_zero=missing_is_zero,
    )
    labeled_available = raw_cohort(
        denominator, keys, labeled(denominator_filters), window, ""
    )
    if not missing_is_zero:
        labeled_available = match(
            "and",
            keys,
            labeled_available,
            raw_cohort(numerator, keys, labeled(numerator_filters), window, ""),
        )
    known = f"({known} or {labeled_available})"
    record_n = suppress_clusterless(record_n, cohort, known)
    record_d = suppress_clusterless(record_d, cohort, known)
    numerator_groups = (
        raw_cohort(numerator, group_keys, numerator_filters, window, "")
        if missing_is_zero
        else available
    )
    observed, invalid = paired_scope(
        rec(numerator, resolution),
        numerator_filters,
        rec(denominator, resolution),
        denominator_filters,
        cohort,
        central,
        numerator_groups,
        available,
    )

    def mode(recorded, current):
        return complete_mode(
            recorded,
            current,
            cohort,
            groups,
            available,
            central,
            observed=observed,
            invalid=invalid,
        )

    if as_ratio:
        return mode(ratio(record_n, record_d), ratio(raw_n, raw_d))
    return mode(record_n, raw_n), mode(record_d, raw_d)


def retained(
    record_names,
    cohort,
    filters,
    evaluate,
    *,
    merge="single",
    prefer_derived=False,
    evidence=None,
):
    labeled_input = (
        evidence(labeled(filters))
        if evidence is not None
        else evaluate(labeled(filters))
    )
    recording = compatible_record(
        record_names, cohort, filters, "", labeled_input, merge=merge
    )
    derived = evaluate(filters)
    if evidence is not None:
        recording = match("unless", cluster + cohort, recording, evidence(filters))
    return (
        f"({derived} or {recording})"
        if prefer_derived
        else f"({recording} or {derived})"
    )


def rate_evidence(name, cohort, filters):
    return f"({select(rec(name, resolution), filters)} or {raw_cohort(name, cluster + cohort, filters, window, '')})"


def completion_pool(expr):
    return f'label_replace({expr}, "deployment_mode", "disaggregated", "deployment_mode", "^decode$")'


def capacity_replica_choice(eligible, samples, filters):
    sources = agg("group", archive_source, samples)
    time = f"({archive_timestamps(filters, '', resolution)} or on ({names(archive_source)}) (0 * {sources}))"
    central = match("and", ["prometheus"], sources, "vector(1)")
    priority = f"(2000000000000 * {central} or 1000000000000 * {sources})"
    score = f"({eligible}) * on ({names(archive_source)}) group_left () ({time} + {priority})"
    return f"topk by ({names(pool)}) (1, {score})"


def capacity_archive_sources(
    name, filters, traffic=(), *, completion=False, raw_traffic=None
):
    """Eligible archive replica identities for an exact capacity denominator."""

    def normalize(vector):
        return completion_pool(vector) if completion else vector

    named_filters = (*filters, 'prometheus!=""')
    named = normalize(archive_series(name, named_filters))
    central = normalize(archive_series(name, (*filters, 'prometheus=""')))
    keys = archive_source + dims
    group_keys = archive_group + dims

    if not name.endswith(resolution):
        # An instantaneous central union must cover any known local view.
        floor = agg("max", pool, named)
        central = f"(({central} >= on ({names(pool)}) group_left () {floor}) or {match('unless', pool, central, floor)})"

    origins = [
        named,
        *(
            archive_series(record, (*requested, 'prometheus!=""'))
            for record, requested in traffic
        ),
    ]
    if raw_traffic:
        origins.append(match("unless", ["prometheus"], raw_traffic, "vector(1)"))

    coverage_name = "aibrix:gateway_capacity_source:present"
    if name.endswith(resolution):
        coverage_name += resolution
    coverage = archive_series(
        coverage_name, (*filters, 'prometheus=""', 'observed_prometheus!=""')
    )
    coverage = normalize(
        f'label_replace({coverage}, "prometheus", "$1", "observed_prometheus", "(.+)")'
    )
    observed = agg("group", keys, coverage)
    covered = agg("group", keys, f"({coverage}) > 0")
    groups = agg("group", group_keys, " or ".join([*origins, observed]))
    expected = agg("count", pool, groups)
    matched = agg(
        "count", pool + replica_labels, match("and", group_keys, covered, groups)
    )
    complete = f"({matched}) == on ({names(pool)}) group_left () ({expected})"
    central_candidates = agg("group", keys, central)
    # Keep marker/denominator on the same central HA replica.
    marked = agg("group", pool, observed)
    eligible_central = f"({match('and', pool + replica_labels, central_candidates, complete)} or {match('unless', pool, central_candidates, marked)})"
    eligible_named = match("and", pool, agg("group", keys, named), f"({expected}) == 1")
    return f"({eligible_central} or {eligible_named})"


def exact_archived_capacity(
    name, filters, traffic=(), *, completion=False, raw_traffic=None
):
    allowed = capacity_archive_sources(
        name, filters, traffic, completion=completion, raw_traffic=raw_traffic
    )
    values = archive_series(name, filters)
    if completion:
        values = completion_pool(values)
    elected = capacity_replica_choice(allowed, values, filters)
    return agg("max", pool, match("and", archive_source + dims, values, elected))


def raw_capacity_groups(
    filters, *, duration="", completion=False, include_legacy=False
):
    metrics = [raw + "_gateway_backend_ready"]
    if include_legacy:
        metrics.append(raw + "_gateway_ready_replicas")
    observations = []
    for metric in metrics:
        series = select(metric, filters)
        if duration:
            series = f"count_over_time({series}[{duration}]) > 0"
        else:
            series = gateway_gauge(metric, filters)
        observations.append(agg("group", archive_group + dims, series))
    groups = f"({' or '.join(observations)})"
    return completion_pool(groups) if completion else groups


def missing_raw_capacity(
    filters,
    capacity_names,
    traffic=(),
    *,
    duration="",
    completion=False,
    include_legacy=False,
    raw_traffic=None,
):
    """Identify pools with known traffic or capacity outside the raw Pod view."""
    ready_groups = raw_capacity_groups(
        filters, duration=duration, completion=completion, include_legacy=include_legacy
    )
    # Centralized rollups describe the entire cluster rather than one scrape
    # installation. Only named installation labels carry origin information.
    capacities = " or ".join(
        archive_series(name, (*filters, 'prometheus!=""')) for name in capacity_names
    )
    if completion:
        capacities = completion_pool(f"({capacities})")
    groups = [
        capacities,
        *(
            archive_series(name, (*requested, 'prometheus!=""'))
            for name, requested in traffic
        ),
    ]
    if raw_traffic:
        groups.append(raw_traffic)
    expected = agg("group", archive_group + dims, " or ".join(groups))
    return agg(
        "group", pool, match("unless", archive_group + dims, expected, ready_groups)
    )


def complete_raw_capacity_window(filters, *, completion=False):
    groups = raw_capacity_groups(
        filters, duration=window, completion=completion, include_legacy=True
    )
    reporting = capacity_window_reporting(
        clusters, window, prefix=raw, labels=archive_group
    )
    incomplete = agg("group", pool, match("unless", archive_group, groups, reporting))
    return match("unless", pool, agg("group", pool, groups), incomplete)


def empty_raw_pool(filters, ready, capacity_names):
    """A live snapshot of every known origin can establish an empty pool."""
    group_keys = archive_group + dims
    named = " or ".join(
        archive_series(name, (*filters, 'prometheus!=""')) for name in capacity_names
    )
    central = " or ".join(
        archive_series(name, (*filters, 'prometheus=""')) for name in capacity_names
    )
    markers = []
    for name in (
        "aibrix:gateway_capacity_source:present",
        "aibrix:gateway_capacity_source:present" + resolution,
    ):
        marker = archive_series(
            name, (*filters, 'prometheus=""', 'observed_prometheus!=""')
        )
        markers.append(
            f'label_replace({marker}, "prometheus", "$1", "observed_prometheus", "(.+)")'
        )
    known = agg("group", group_keys, " or ".join([named, *markers]))
    global_only = match("unless", pool, agg("group", group_keys, central), known)
    expected = f"({known} or {global_only})"
    reporting = fresh_reporting(
        [select(raw + "_gateway_capacity_reporting", clusters)], archive_group
    )
    missing = agg("group", pool, match("unless", archive_group, expected, reporting))
    full = match("unless", pool, agg("group", pool, expected), missing)
    return match("unless", pool, full, ready)


def fleet(filters):
    instantaneous = "aibrix:gateway_ready_replicas:max"
    averaged = "aibrix:gateway_ready_replicas:avg" + resolution
    ready = ready_capacity(filters, prefix=raw)
    incomplete = missing_raw_capacity(
        filters, (instantaneous, averaged), include_legacy=True
    )
    current = match("unless", pool, ready, incomplete)
    raw_groups = raw_capacity_groups(filters, include_legacy=True)
    stored_instant = exact_archived_capacity(
        instantaneous, filters, ((averaged, filters),), raw_traffic=raw_groups
    )
    stored_average = exact_archived_capacity(
        averaged, filters, ((instantaneous, filters),), raw_traffic=raw_groups
    )
    labeled_input = f"({select(instantaneous, labeled(filters))} or {select(averaged, labeled(filters))} or {raw_capacity_groups(labeled(filters), include_legacy=True)})"
    stored = suppress_clusterless(
        f"({stored_instant} or {stored_average})", dims, labeled_input
    )
    stored = match(
        "unless",
        pool,
        stored,
        empty_raw_pool(filters, ready, (instantaneous, averaged)),
    )
    # Only a compatible recorded capacity can replace an incomplete raw view.
    return f"({current} or {stored})"


# Record and raw paths retain the same labels. Legacy observations can be
# classified only when their serving_config identifies a routed request.
def label_vector(**labels):
    vector = "vector(1)"
    for key, value in labels.items():
        if value:
            vector = f'label_replace({vector}, "{key}", "{value}", "", ".*")'
    return vector


def routed_requests(filters, *, legacy_success=False):
    selected = view("requests_completed", (*filters, 'route_state=~"routed|"'))
    if legacy_success:
        mask = " or ".join(
            label_vector(serving_config="unattributed", status=status)
            for status in ("rejected", "cancelled", "error", "")
        )
        return match(
            "unless", ["route_state", "serving_config", "status"], selected, f"({mask})"
        )
    return match(
        "unless",
        ["route_state", "serving_config"],
        selected,
        label_vector(serving_config="unattributed"),
    )


set_targets(
    2,
    [
        (
            agg("sum", cluster + ["model"], view("requests_arrived", model)),
            geography_legend + " / {{model}} offered",
        ),
        (
            agg(
                "sum", cluster + ["model", "status"], view("requests_completed", model)
            ),
            geography_legend + " / {{model}} {{status}}",
        ),
    ],
)
set_targets(3, [(fleet(hardware + (mode,)), metrics_legend)])
panels[3]["description"] = (
    "Ready backends are counted once per Pod and model. During a mixed-version rollout "
    "the count is the greater of the per-pod union and the largest legacy gateway view."
)
completion_capacity_filters = hardware + ('deployment_mode=~"aggregated|decode"', mode)
completion_traffic = (
    (rec("requests_completed_by_route", resolution), routed_scope),
    (rec("requests_completed", resolution), routed_scope),
)
completion_raw_groups = raw_cohort(
    "requests_completed_by_route", archive_group + dims, routed_scope, window, ""
)
requested_raw = completion_pool(ready_capacity(completion_capacity_filters, prefix=raw))
requested_legacy = exact_archived_capacity(
    "aibrix:gateway_ready_replicas:max",
    completion_capacity_filters,
    completion_traffic,
    completion=True,
)
reporting = select("aibrix:gateway_capacity_reporting:present", clusters)
older_capacity = select("aibrix:gateway_ready_replicas:max", clusters)
reported = agg("group", cluster, f"{reporting} or {older_capacity}")
capacity_samples = f"sum_over_time(({requested_legacy})[{window}:30s])"
reporting_samples = f"count_over_time(({reported})[{window}:30s])"
average_capacity = (
    f"({capacity_samples} / on ({names(cluster)}) group_left () {reporting_samples})"
)
old_reporters = [reporting, older_capacity]
old_window = match(
    "and",
    cluster,
    fresh_reporting(old_reporters, cluster),
    fresh_reporting(old_reporters, cluster, " offset " + window),
)
average_capacity = match("and", cluster, average_capacity, old_window)
stored_capacity = exact_archived_capacity(
    "aibrix:gateway_ready_replicas:avg" + resolution,
    completion_capacity_filters,
    completion_traffic,
    completion=True,
    raw_traffic=completion_raw_groups,
)
# Prefer the physical backend union where raw data is available.
raw_report = capacity_reporting(clusters, prefix=raw)
raw_average = f"sum_over_time(({requested_raw})[{window}:30s]) / on ({names(cluster)}) group_left () (count_over_time(({raw_report})[{window}:30s]))"
incomplete_replica_view = missing_raw_capacity(
    completion_capacity_filters,
    (
        "aibrix:gateway_ready_replicas:max",
        "aibrix:gateway_ready_replicas:avg" + resolution,
    ),
    completion_traffic,
    duration=window,
    completion=True,
    include_legacy=True,
    raw_traffic=completion_raw_groups,
)
raw_average = match("unless", pool, raw_average, incomplete_replica_view)
raw_average = match(
    "and",
    pool,
    raw_average,
    complete_raw_capacity_window(completion_capacity_filters, completion=True),
)
# Legacy instantaneous archive reconstruction uses only archived observations.
average_capacity = f"({raw_average} or {stored_capacity} or {average_capacity})"
set_targets(
    4,
    [
        (
            ratio(
                agg("sum", pool, routed_requests(routed_scope, legacy_success=True)),
                average_capacity,
            ),
            metrics_legend,
        )
    ],
)
panels[4]["description"] = (
    "Routed completions divided by readiness over the same window. Intervals with a reporting "
    "gateway and no matching pool count as zero capacity. P/D load uses decode capacity. "
    "Legacy successes can contribute when they match a ready pool and the emitter has no route state."
)
set_targets(
    5,
    [
        (
            agg(
                "sum",
                serving + ["token_type"],
                view(
                    "tokens",
                    routed_scope
                    + ('token_type=~"input|output|computed_input|cached_input"',),
                ),
            ),
            legend + " {{token_type}}",
        )
    ],
)


def quantiles(stem, indexes, provenance=False, text=""):
    filters = routed_scope + ((source,) if provenance else ())
    cohort = dims + (["source"] if provenance else [])
    buckets = stem + "_bucket"
    values = agg(
        "sum",
        cluster + cohort + ["le"],
        bucket_view(buckets, filters, window, resolution, ""),
    )
    labeled_buckets = (*labeled(filters), 'le="+Inf"')
    labeled_history = select(rec(buckets, resolution), labeled_buckets)
    labeled_live = raw_cohort(buckets, cohort, labeled_buckets, window, "")
    evidence = rate_evidence(buckets, cohort, (*filters, 'le="+Inf"'))
    if stem in tail_metrics:
        extended = select(
            compatible_name(stem, "extended", resolution), (*filters, 'le="+Inf"')
        )
        extended_live = raw_cohort(
            buckets,
            cluster + cohort,
            (*filters, 'le="+Inf"'),
            window,
            "",
            metric=tail_name(stem) + "_bucket",
        )
        evidence = f"({evidence} or {extended} or {extended_live})"
    out = []
    for q in indexes:
        scalar = compatible_record(
            (f"aibrix:perf_{stem}:p{q}_" + resolution,),
            cohort,
            filters,
            "",
            f"({labeled_history} or {labeled_live})",
            merge="single",
        )
        scalar = match("unless", cluster + cohort, scalar, evidence)
        expr = f"(histogram_quantile(0.{q}, {values}) or {scalar})"
        name = metrics_legend + (" {{source}}" if provenance else "") + f" {text}P{q}"
        out.append((expr, name))
    return out


for panel, stem in (
    (7, "gateway_queue_wait_ms"),
    (8, "engine_queue_wait_ms"),
    (9, "gateway_e2e_ms"),
    (11, "ttft_ms"),
    (12, "tpot_ms"),
):
    set_targets(panel, quantiles(stem, (50, 95, 99, 90), provenance=panel in (11, 12)))
    panels[panel]["title"] = panels[panel]["title"].replace(
        "P50 / P95 / P99", "P50 / P90 / P95 / P99"
    )
set_targets(
    13,
    quantiles("prefill_ms", (50, 95), text="prefill ")
    + quantiles("generation_ms", (50, 95), text="generation ")
    + quantiles("prefill_ms", (90, 99), text="prefill ")
    + quantiles("generation_ms", (90, 99), text="generation "),
)
panels[13]["title"] = panels[13]["title"].replace("P50 / P95", "P50 / P90 / P95 / P99")
panels[9]["description"] += (
    " Tail estimates use extended bounds when legacy-only samples in the pool fit within the common 150s bound."
)
panels[13]["description"] += (
    " Generation uses extended bounds where the contributing histograms support them."
)


def paired_ratio(filters):
    return paired_views(
        "paired_tpot_total",
        (*filters, 'source="gateway_observed"'),
        "paired_tpot_total",
        (*filters, 'source="engine_native"'),
        dims,
        as_ratio=True,
    )


set_targets(
    14,
    [
        (
            retained(
                ("aibrix:perf_paired_tpot_ratio:" + resolution,),
                dims,
                routed_scope,
                paired_ratio,
                prefer_derived=True,
                evidence=lambda f: rate_evidence("paired_tpot_total", dims, f),
            ),
            metrics_legend + " paired ratio",
        )
    ],
)


def paired_mape(filters):
    return paired_views(
        "paired_relative_error_sum",
        filters,
        "paired_relative_error_count",
        filters,
        dims,
        as_ratio=True,
    )


set_targets(
    30,
    [
        (
            retained(
                ("aibrix:perf_paired_tpot_mape:" + resolution,),
                dims,
                routed_scope,
                paired_mape,
                prefer_derived=True,
                evidence=lambda f: rate_evidence(
                    "paired_relative_error_count", dims, f
                ),
            ),
            metrics_legend + " MAPE",
        )
    ],
)


# Engine rank labels are data, rather than scrape identity. Keep them until
# summing samples; one selected scrape preserves every real rank at an endpoint.
def native_choice(duration):
    names = (
        "vllm:num_requests_running",
        "vllm:request_time_per_output_token_seconds_count",
        "vllm:inter_token_latency_seconds_count",
        "vllm:kv_cache_usage_perc",
        "vllm:request_time_per_output_token_seconds_bucket",
        "vllm:inter_token_latency_seconds_bucket",
    )
    anchors = [
        select(
            name, engine_scope + (('le="+Inf"',) if name.endswith("_bucket") else ())
        )
        for name in names
    ]
    samples = scrape_window_samples(anchors, duration)
    active = fresh_reporting(anchors, scrape)
    baseline = fresh_reporting(anchors, scrape, " offset " + duration)
    return choose_scrape(samples, active, baseline)


def native(metric, duration, gauge=False, extra=()):
    expr = (
        select("", (f'__name__="{metric}"', *engine_scope, *extra))
        if extra
        else select(metric, engine_scope)
    )
    if gauge:
        expr = f"({expr}) and ignoring (__name__) (timestamp({expr}) >= time() - 30)"
    else:
        expr = f"rate({expr}[{duration}])"
    return match("and", scrape, expr, native_choice(duration))


native_baseline = []
for stem, label in (
    ("request_time_per_output_token_seconds", "per-request TPOT"),
    ("inter_token_latency_seconds", "per-token ITL"),
):
    grouped = agg(
        "sum", cluster + ["model_name", "le"], native(f"vllm:{stem}_bucket", window)
    )
    native_baseline.append(
        (
            f"1000 * histogram_quantile(0.95, {grouped})",
            geography_legend + " / {{model_name}} " + label,
        )
    )
set_targets(29, native_baseline)

buckets = [
    (0, 4, "<=4"),
    (5, 8, "5-8"),
    (9, 16, "9-16"),
    (17, 32, "17-32"),
    (33, 64, "33-64"),
    (65, 128, "65-128"),
    (129, None, "129+"),
]


def bar(panel, vector, labels):
    for i, (_, _, bound) in enumerate(buckets, 1):
        pattern = bound.replace("+", "[+]")
        vector = f'label_replace({vector}, "bucket_order", "{i}", "concurrency_bucket", "^{pattern}$")'
    labels = ", ".join(
        f'"{l}"' for l in ["bucket_order", "concurrency_bucket", *labels]
    )
    set_targets(
        panel,
        [(f'label_join({vector}, "replica_load", " / ", {labels})', "")],
        instant=True,
        format="table",
    )


curve_scope = routed_scope + (source,)
curve_legend = pool + ["source"]
for panel, stem in ((16, "ttft"), (17, "tpot")):
    prefix = "concurrency_" + stem

    def average(filters, prefix=prefix):
        return paired_views(
            prefix + "_ms_sum",
            filters,
            prefix + "_count",
            filters,
            curve_legend[len(cluster) :] + ["concurrency_bucket"],
            as_ratio=True,
        )

    bar(
        panel,
        retained(
            (f"aibrix:perf_{prefix}_ms:mean" + resolution,),
            curve_legend[len(cluster) :] + ["concurrency_bucket"],
            curve_scope,
            average,
            prefer_derived=True,
            evidence=lambda f, prefix=prefix: rate_evidence(
                prefix + "_count",
                curve_legend[len(cluster) :] + ["concurrency_bucket"],
                f,
            ),
        ),
        curve_legend,
    )


def estimated(filters):
    return "1000 * " + paired_views(
        "concurrency_running_sum",
        filters,
        "concurrency_tpot_ms_sum",
        filters,
        curve_legend[len(cluster) :] + ["concurrency_bucket"],
        as_ratio=True,
    )


estimate_recordings = (
    "aibrix:perf_concurrency_inflight_throughput_estimate:mean" + resolution,
    "aibrix:perf_concurrency_decode_throughput_tok_per_s:mean" + resolution,
)
bar(
    33,
    retained(
        estimate_recordings,
        curve_legend[len(cluster) :] + ["concurrency_bucket"],
        curve_scope,
        estimated,
        prefer_derived=True,
        evidence=lambda f: rate_evidence(
            "concurrency_tpot_ms_sum",
            curve_legend[len(cluster) :] + ["concurrency_bucket"],
            f,
        ),
    ),
    curve_legend,
)


def engine_curve(filters):
    cohort = dims + ["concurrency_bucket"]
    keys = cluster + cohort
    sample = curve_sample(filters, prefix=raw)
    record_n = "aibrix:perf_concurrency_engine_throughput_sum:avg" + resolution
    record_d = "aibrix:perf_concurrency_engine_throughput_count:avg" + resolution
    n = f"sum_over_time(({agg('sum', keys, sample)})[{window}:15s])"
    d = f"sum_over_time(({agg('count', keys, sample)})[{window}:15s])"
    scoped = curve_sample(filters, prefix=raw, by_source=True)
    raw_groups = agg(
        "group",
        archive_group + cohort,
        f"count_over_time(({scoped})[{window}:15s]) > 0",
    )
    saved_n, saved_d, _, groups, central = paired_archives(
        record_n, filters, record_d, filters, cohort
    )
    observed, invalid = paired_scope(
        record_n, filters, record_d, filters, cohort, central, raw_groups, raw_groups
    )
    return complete_mode(
        ratio(saved_n, saved_d),
        ratio(n, d),
        cohort,
        groups,
        raw_groups,
        central,
        observed=observed,
        invalid=invalid,
    )


# Preserve the engine-only vLLM comparison for scrape targets without a
# Kubernetes pod identity. It is visible only when no serving filters apply.
engine_id = endpoint + ["model_name"]
unmapped = scope(routed_scope, ["serving_config", "gpu_type", "deployment_mode"])
unmapped += ('namespace=""', 'pod=""', '__name__=~"$engine:.*"')
unmapped_running = agg(
    "sum",
    engine_id,
    native("vllm:num_requests_running", "1m", gauge=True, extra=unmapped),
)
unmapped_tokens = agg(
    "sum", engine_id, native("vllm:generation_tokens_total", "1m", extra=unmapped)
)
unmapped_sample = bucketed_throughput(unmapped_running, unmapped_tokens, engine_id)
unmapped_curve = ratio(
    f"sum_over_time(({agg('sum', cluster + ['model_name', 'concurrency_bucket'], unmapped_sample)})[{window}:15s])",
    f"sum_over_time(({agg('count', cluster + ['model_name', 'concurrency_bucket'], unmapped_sample)})[{window}:15s])",
)
unmapped_curve = f'label_replace({unmapped_curve}, "model", "$1", "model_name", "(.+)")'
for key, value in (
    ("serving_config", "unattributed"),
    ("gpu_type", "unknown"),
    ("engine", "vllm"),
    ("deployment_mode", "unknown"),
):
    unmapped_curve = f'label_replace({unmapped_curve}, "{key}", "{value}", "", ".*")'
throughput = engine_curve(routed_scope)
bar(
    18,
    f"({throughput} or {agg('sum', pool + ['concurrency_bucket'], unmapped_curve)})",
    pool,
)
panels[18]["title"] = "Measured Replica Output Throughput vs. Running Requests"
panels[18]["description"] = (
    "Observed output tokens/s per replica grouped by serving pool. Each sample uses a one-minute "
    "token rate only when engine running requests stay in the same concurrency bucket throughout "
    "that interval. The curve averages replica observations within each bucket. An engine-only "
    "vLLM scrape without pod identity appears under unattributed/unknown when serving filters are All."
)


def token_ratio(
    numerator, numerator_type, denominator, denominator_type, *, missing_is_zero=False
):
    inputs = paired_views(
        numerator,
        (*routed_scope, f'token_type="{numerator_type}"'),
        denominator,
        (*routed_scope, f'token_type="{denominator_type}"'),
        dims + ["lora_adapter"],
        missing_is_zero=missing_is_zero,
    )
    return ratio(*(agg("sum", serving, part) for part in inputs))


set_targets(
    20,
    [
        (
            token_ratio("token_usage_sum", token, "token_usage_count", token),
            legend + " " + token,
        )
        for token in ("input", "output")
    ],
)
panels[20]["description"] += (
    " Both totals come from the same per-field observations, including during a gateway rollout."
)
set_targets(
    21,
    [
        (
            token_ratio("tokens", "cached_input", "tokens", "input_with_cache_metrics"),
            legend,
        )
    ],
)
set_targets(
    22,
    [
        (
            token_ratio(
                "tokens",
                "input_with_cache_metrics",
                "tokens",
                "input",
                missing_is_zero=True,
            ),
            legend,
        )
    ],
)

outcome = cluster + ["model", "status"]
errors = ('status!="success"',)
set_targets(
    25,
    [
        (
            agg("sum", outcome, routed_requests(routed_scope + errors)),
            geography_legend + " / {{model}} {{status}} (routed)",
        ),
        (
            agg(
                "sum",
                outcome,
                view(
                    "requests_completed", model + errors + ('route_state="unrouted"',)
                ),
            ),
            geography_legend + " / {{model}} {{status}} (no final target assigned)",
        ),
        (
            agg(
                "sum",
                outcome,
                view(
                    "requests_completed",
                    model
                    + errors
                    + ('route_state=""', 'serving_config="unattributed"'),
                ),
            ),
            geography_legend + " / {{model}} {{status}} (legacy route unknown)",
        ),
    ],
)
panels[25]["description"] = (
    "Routed outcomes follow serving and hardware filters. Outcomes without a final target use model and cluster scope. "
    "They include P/D prefill failures before decode target assignment. Legacy series with an unknown route appear separately."
)
set_targets(
    26,
    [
        (
            fleet(hardware + ('deployment_mode=~"prefill|decode|encode"', mode)),
            metrics_legend,
        )
    ],
)
legacy_prefill = select("gateway_prefill_time_bucket_total", model)
# The selected Gateway scrape may expose several targets and LoRA adapters.
# Sum those series; only scrape copies of the same Gateway are excluded.
prefill_samples = scrape_window_samples((legacy_prefill,), window)
prefill_active = agg("group", scrape, legacy_prefill)
prefill_baseline = agg("group", scrape, legacy_prefill + " offset " + window)
prefill_fallback = choose_scrape(prefill_samples, prefill_active, prefill_baseline)
prefill_choice = f"({gateway_choice(window, clusters, prefix=raw)} or on ({names(endpoint)}) {prefill_fallback})"

prefill = agg(
    "sum",
    cluster + ["model", "bucket"],
    match("and", scrape, f"rate({legacy_prefill}[{window}])", prefill_choice),
)
set_targets(31, [(prefill, geography_legend + " / {{model}} {{bucket}}")])

field_key = cluster + field[:-1]
coverage_inputs = paired_views(
    "field_observation",
    model + (source, 'status="observed"'),
    "field_observation",
    model + (source, 'status!="ineligible"'),
    field[:-1],
    missing_is_zero=True,
    as_ratio=True,
)
set_targets(
    27,
    [
        (
            coverage_inputs,
            geography_legend + " / {{model}} {{field}} [{{source}}]",
        )
    ],
)
set_targets(
    28,
    [(view("collector_dropped_records", clusters), geography_legend + " / {{reason}}")],
)

# An instant subquery is evaluated at the selected end. Its own 24 hourly
# timestamps remain aligned even when the dashboard is on an absolute range.
heat = panels[32]
heat.update(
    type="table",
    description="Offered requests/s for the 24 UTC hours ending at the selected hour, aligned with the same hours on each of the prior six days.",
)
for property_name in ("timeFrom", "interval", "maxDataPoints"):
    heat.pop(property_name, None)
heat["options"] = {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}}
heat["transformations"] = [
    {"id": "joinByField", "options": {"byField": "Time", "mode": "outer"}},
    {"id": "organize", "options": {"renameByName": {"Time": "UTC hour"}}},
]
heat["fieldConfig"] = {
    "defaults": {
        "unit": "reqps",
        "color": {"mode": "continuous-BlYlRd"},
        "fieldMinMax": False,
        "custom": {"cellOptions": {"type": "color-background", "mode": "basic"}},
        "mappings": [
            {
                "type": "special",
                "options": {
                    "match": value,
                    "result": {"text": "—", "color": "transparent"},
                },
            }
            for value in ("nan", "null")
        ],
    },
    "overrides": [
        {
            "matcher": {"id": "byName", "options": "UTC hour"},
            "properties": [
                {"id": "unit", "value": "time:HH:mm"},
                {"id": "custom.width", "value": 100},
                {"id": "custom.cellOptions", "value": {"type": "auto"}},
            ],
        }
    ],
}
heat_targets = []
for day in range(7):
    offset = f" offset {day}d" if day else ""
    raw_traffic = "sum(" + view("requests_arrived", model, "1h", "1h", offset) + ")"
    heat_targets.append(
        (
            f"({raw_traffic} or vector(0/0))[24h:1h]",
            "Selected day" if not day else f"{day}d earlier",
        )
    )
set_targets(32, heat_targets, instant=True, format="time_series")

append_charts(
    6,
    [
        (
            34,
            "Daily Offered Traffic and Peak / Off-Peak",
            "Hourly offered requests and the highest and lowest hourly rates in each trailing 24h window. Missing intervals remain empty.",
            "reqps",
        ),
    ],
)
hourly = agg("sum", cluster + ["model"], view("requests_arrived", model, "1h", "1h"))
set_targets(
    34,
    [
        (hourly, geography_legend + " / {{model}} hourly offered"),
        (f"max_over_time(({hourly})[24h:1h])", geography_legend + " / {{model}} peak"),
        (
            f"min_over_time(({hourly})[24h:1h])",
            geography_legend + " / {{model}} off-peak",
        ),
    ],
)

append_charts(
    24,
    [
        (
            35,
            "Input Tokens per Request (P50 / P90 / P95 / P99)",
            "Mergeable observed input-token histogram. Requested usage values of zero are included.",
            "short",
        ),
        (
            36,
            "Output Tokens per Request (P50 / P90 / P95 / P99)",
            "Mergeable observed output-token histogram. Requests without usage are omitted.",
            "short",
        ),
        (
            37,
            "Tokens/s per Ready GPU",
            "Completed output token rate or engine prefill prompt rate per time-averaged declared GPU device allocated exclusively to that serving pool.",
            "suffix: tok/s/GPU",
        ),
        (
            38,
            "Completed Requests/s per Ready GPU",
            "Successful routed or engine prefill completion rate per time-averaged declared GPU device allocated exclusively to that serving pool.",
            "suffix: req/s/GPU",
        ),
        (
            39,
            "GPU Utilization by Serving Pool",
            "Average device utilization for exclusively mapped workload pods. DCGM must provide a pod mapping.",
            "percentunit",
        ),
        (
            40,
            "Ready GPU Devices by Serving Pool",
            "Declared NVIDIA full GPU devices in ready, non-quarantined backend pods with unambiguous model ownership. Pools with incomplete device counts are omitted.",
            "short",
        ),
    ],
)
for panel, token_type in ((35, "input"), (36, "output")):
    filters = (*routed_scope, f'token_type="{token_type}"')
    size = agg(
        "sum",
        pool + ["le"],
        bucket_view("request_usage_tokens_bucket", filters, window, resolution, ""),
    )
    set_targets(
        panel,
        [
            (f"histogram_quantile(0.{q}, {size})", metrics_legend + f" P{q}")
            for q in (50, 90, 95, 99)
        ],
    )


def gpu_capacity_view(filters):
    filters = (*filters, 'gpu_type!~".*(-shared|-mig).*"')
    ready = ready_capacity(filters, prefix=raw)
    live = unique_gpu_capacity(filters, prefix=raw)
    instantaneous_name = "aibrix:gateway_ready_gpu_devices:sum"
    averaged_name = "aibrix:gateway_ready_gpu_devices:avg" + resolution
    raw_groups = raw_capacity_groups(filters)
    instantaneous = exact_archived_capacity(
        instantaneous_name, filters, ((averaged_name, filters),), raw_traffic=raw_groups
    )
    averaged = exact_archived_capacity(
        averaged_name, filters, ((instantaneous_name, filters),), raw_traffic=raw_groups
    )
    incomplete = missing_raw_capacity(filters, (instantaneous_name, averaged_name))
    unknown_allocation = match("unless", pool, ready, live)
    live = match("unless", pool, live, incomplete)
    stored = match(
        "unless", pool, f"({instantaneous} or {averaged})", unknown_allocation
    )
    stored = match(
        "unless",
        pool,
        stored,
        empty_raw_pool(filters, ready, (instantaneous_name, averaged_name)),
    )
    return f"({live} or {stored})"


gpu_ready = gpu_capacity_view(hardware + (mode,))
set_targets(40, [(gpu_ready, metrics_legend)])


def gpu_average(filters, traffic, *, completion=False, raw_traffic=None):
    filters = (*filters, 'gpu_type!~".*(-shared|-mig).*"')
    capacity_name = "aibrix:gateway_ready_gpu_devices:avg" + resolution
    instantaneous_name = "aibrix:gateway_ready_gpu_devices:sum"
    stored = exact_archived_capacity(
        capacity_name,
        filters,
        traffic,
        completion=completion,
        raw_traffic=raw_traffic,
    )
    devices = unique_gpu_capacity(filters, prefix=raw)
    ready = ready_capacity(filters, prefix=raw)
    live = average_gpu_capacity(
        devices, ready, capacity_reporting(clusters, prefix=raw), window
    )
    available = f"count_over_time(({ready})[{window}:30s]) > 0"
    if completion:
        live = completion_pool(live)
        available = completion_pool(available)
    unknown_allocation = match("unless", pool, available, live)
    incomplete = missing_raw_capacity(
        filters,
        (capacity_name, instantaneous_name),
        traffic,
        duration=window,
        completion=completion,
        raw_traffic=raw_traffic,
    )
    live = match("unless", pool, live, incomplete)
    live = match(
        "and", pool, live, complete_raw_capacity_window(filters, completion=completion)
    )
    # Missing allocation in an observed pool cannot borrow an old capacity.
    return f"({live} or {match('unless', pool, stored, unknown_allocation)})"


known_output_filters = (
    routed_scope + ('token_type="output"', 'serving_config!~"|unattributed"'),
    routed_scope
    + (
        'token_type="output"',
        'serving_config=~"|unattributed"',
        'gpu_type!~"|unknown"',
    ),
)
ambiguous_output = routed_scope + (
    'serving_config=~"|unattributed"',
    'gpu_type=~"|unknown"',
)
output_traffic = (
    *((rec("tokens", resolution), filters) for filters in known_output_filters),
    (rec("routed_output_tokens", resolution), ambiguous_output),
)
output_raw_groups = (
    "("
    + " or ".join(
        raw_cohort(name, archive_group + dims, filters, window, "")
        for name, filters in (
            *(("tokens", filters) for filters in known_output_filters),
            ("routed_output_tokens", ambiguous_output),
        )
    )
    + ")"
)
average_devices = gpu_average(
    completion_capacity_filters,
    output_traffic,
    completion=True,
    raw_traffic=output_raw_groups,
)
request_devices = gpu_average(
    completion_capacity_filters,
    completion_traffic,
    completion=True,
    raw_traffic=completion_raw_groups,
)
ambiguous_routed = view("routed_output_tokens", ambiguous_output)
old_tokens = agg(
    "group",
    archive_group + dims,
    f"({select(rec('tokens', resolution), (*ambiguous_output, 'token_type="output"'))}) > 0",
)
new_tokens = observation_groups(
    (rec("routed_output_tokens", resolution),), dims, ambiguous_output
)
covered, _ = central_coverage(
    (rec("routed_output_tokens", resolution),), dims, ambiguous_output
)
covered = agg("group", archive_group + dims, covered)
uncovered = agg(
    "group",
    pool,
    match("unless", archive_group + dims, old_tokens, f"({new_tokens} or {covered})"),
)
bad_route = f"({uncovered} or {select('aibrix:perf_routed_output_tokens:incomplete' + resolution, ambiguous_output)} or {incomplete_routed_output(routed_scope, window, prefix=raw)})"
ambiguous_routed = match("unless", pool, ambiguous_routed, bad_route)
ambiguous_labels = (
    "("
    + " or ".join(
        label_vector(serving_config=sc, gpu_type=gpu)
        for sc in ("", "unattributed")
        for gpu in ("", "unknown")
    )
    + ")"
)
attributed_output = match(
    "unless",
    ["serving_config", "gpu_type"],
    view("tokens", routed_scope + ('token_type="output"',)),
    ambiguous_labels,
)
output = agg("sum", pool, f"({attributed_output} or {ambiguous_routed})")
success_filters = routed_scope + ('status="success"', 'route_state=~"routed|"')
successful = agg(
    "sum",
    pool,
    match(
        "unless",
        ["route_state", "serving_config", "gpu_type"],
        view("requests_completed", success_filters),
        ambiguous_labels,
    ),
)


set_targets(
    23,
    [
        (
            agg(
                "avg",
                cluster + ["model_name"],
                native("vllm:kv_cache_usage_perc", window, gauge=True),
            ),
            geography_legend + " / {{model_name}} KV cache",
        ),
        (
            dcgm_utilization(clusters, pod_mapping=False),
            geography_legend + " / {{Hostname}} GPU {{gpu}} {{UUID}}",
        ),
    ],
)


def utilization_view(filters):
    filters = (*filters, 'gpu_type!~".*(-shared|-mig).*"')
    count_name = "aibrix:gateway_gpu_utilization:count" + resolution
    sum_name = "aibrix:gateway_gpu_utilization:sum" + resolution
    allowed = capacity_archive_sources(
        count_name,
        filters,
        ((sum_name, filters),),
        raw_traffic=raw_capacity_groups(filters, duration=window),
    )
    n, d, _, _, _ = paired_archives(
        sum_name, filters, count_name, filters, dims, allowed_sources=allowed
    )
    live_n, live_d = (
        f"sum_over_time(({value})[{window}:30s])"
        for value in gpu_utilization(filters, prefix=raw)
    )
    archived = ratio(n, d)
    incomplete = missing_raw_capacity(
        filters,
        (count_name, sum_name, "aibrix:gateway_ready_gpu_devices:avg" + resolution),
        duration=window,
    )
    current = match("unless", pool, ratio(live_n, live_d), incomplete)
    current = match("and", pool, current, complete_raw_capacity_window(filters))
    return f"({current} or {archived})"


set_targets(39, [(utilization_view(routed_scope), metrics_legend)])

append_charts(
    None,
    [
        (
            41,
            "P/D Engine Token Throughput by Role",
            "Engine-native prefill prompt tokens/s and decode generation tokens/s for vLLM and SGLang. Requires engine scrapes with Kubernetes pod labels.",
            "suffix: tok/s",
        ),
        (
            42,
            "P/D Engine Scheduler Queue by Role (P50 / P95 / P99)",
            "Separate engine-native queue latency for prefill and decode pods. Requires engine scrapes with Kubernetes pod labels.",
            "ms",
        ),
    ],
)


def pd_engine_view(name, labels, filters):
    recording = rec(name, resolution)
    family = (recording,)
    live = pd_counter(name, labels, window, filters, prefix=raw)
    raw_groups = agg(
        "group",
        archive_group + dims,
        pd_counter(name, labels, window, filters, prefix=raw, by_source=True),
    )
    central = valid_central(family, dims, filters, raw_groups=raw_groups)
    observed = eligible_groups(family, dims, filters, "", central)
    if "le" in labels:
        read, groups, central = stored_histogram_reader(
            family, dims, filters, "", resolution, raw_groups=raw_groups
        )
        saved = read(recording)
    else:
        saved = stored_samples(recording, filters, cohort=dims, raw_groups=raw_groups)
        groups = observed
    return complete_mode(
        saved, live, dims, groups, raw_groups, central, observed=observed
    )


prefill_filters = routed_scope + ('deployment_mode="prefill"',)
prefill_tokens = pd_engine_view("pd_prefill_tokens", [], prefill_filters)
prefill_requests = pd_engine_view("pd_prefill_requests", [], prefill_filters)


def pd_devices(name):
    return gpu_average(prefill_filters, ((rec(name, resolution), prefill_filters),))


prefill_devices = pd_devices("pd_prefill_tokens")
prefill_request_devices = pd_devices("pd_prefill_requests")
set_targets(
    37,
    [
        (ratio(output, average_devices), metrics_legend + " output"),
        (ratio(prefill_tokens, prefill_devices), metrics_legend + " prompt"),
    ],
)
set_targets(
    38,
    [
        (ratio(successful, request_devices), metrics_legend + " gateway completions"),
        (
            ratio(prefill_requests, prefill_request_devices),
            metrics_legend + " prefill completions",
        ),
    ],
)
set_targets(
    41,
    [
        (
            pd_engine_view(
                "pd_prefill_tokens",
                [],
                routed_scope + ('deployment_mode="prefill"',),
            ),
            metrics_legend + " prompt",
        ),
        (
            pd_engine_view(
                "pd_decode_tokens",
                [],
                routed_scope + ('deployment_mode="decode"',),
            ),
            metrics_legend + " generated",
        ),
    ],
)
pd_queue = agg(
    "sum",
    pool + ["le"],
    pd_engine_view(
        "pd_queue_seconds_bucket",
        ["le"],
        routed_scope + ('deployment_mode=~"prefill|decode"',),
    ),
)
set_targets(
    42,
    [
        (f"1000 * histogram_quantile(0.{q}, {pd_queue})", metrics_legend + f" P{q}")
        for q in (50, 95, 99)
    ],
)

append_charts(
    None,
    [
        (
            43,
            "Running Requests by Serving Pool",
            "Window average of engine running requests summed across independent replica/rank pools.",
            "short",
        ),
        (
            44,
            "Waiting Requests by Serving Pool",
            "Window average of queued engine requests summed across independent replica/rank pools.",
            "short",
        ),
        (
            45,
            "KV Cache Utilization by Serving Pool",
            "Mean of observed per-replica KV cache usage. SGLang DP pools are weighted by token capacity within each replica when available.",
            "percentunit",
        ),
        (
            46,
            "Ready Prefill / Decode Replica Ratio",
            "Ready prefill replicas divided by ready decode replicas for the selected model, engine and geography. Serving filters apply to both roles.",
            "short",
        ),
    ],
)


def state_groups(state, filters):
    observations = []
    for metric in native_state_metrics[state]:
        series = native_series(metric, filters, prefix=raw, by_source=True)
        valid = f"({series}) >= 0"
        if state == "kv":
            valid = f"({valid}) <= 1"
        observations.append(
            agg(
                "group",
                archive_group + dims,
                f"count_over_time(({valid})[{window}:30s]) > 0",
            )
        )
    return "(" + " or ".join(observations) + ")"


for panel, state in ((43, "running"), (44, "waiting")):
    metric = "aibrix:perf_engine_" + state + ":avg" + resolution
    sources = state_groups(state, routed_scope)
    central = valid_central((metric,), dims, routed_scope, raw_groups=sources)
    stored = stored_samples(metric, routed_scope, cohort=dims, raw_groups=sources)
    groups = eligible_groups((metric,), dims, routed_scope, "", central)
    current = f"avg_over_time(({native_gauge(state, routed_scope, prefix=raw)})[{window}:15s])"
    set_targets(
        panel,
        [
            (
                complete_mode(stored, current, dims, groups, sources, central),
                metrics_legend,
            )
        ],
    )

kv_sum = "aibrix:perf_engine_kv_sum:avg" + resolution
kv_count = "aibrix:perf_engine_kv_count:avg" + resolution
kv_sources = state_groups("kv", routed_scope)
kv_n, kv_d, _, kv_groups, kv_central = paired_archives(
    kv_sum, routed_scope, kv_count, routed_scope, dims
)
kv = native_gauge("kv", routed_scope, prefix=raw, per_pod=True)
kv_raw = tuple(
    f"sum_over_time(({agg(op, pool, kv)})[{window}:15s])" for op in ("sum", "count")
)
kv_observed, kv_invalid = paired_scope(
    kv_sum,
    routed_scope,
    kv_count,
    routed_scope,
    dims,
    kv_central,
    kv_sources,
    kv_sources,
)
set_targets(
    45,
    [
        (
            complete_mode(
                ratio(kv_n, kv_d),
                ratio(*kv_raw),
                dims,
                kv_groups,
                kv_sources,
                kv_central,
                observed=kv_observed,
                invalid=kv_invalid,
            ),
            metrics_legend,
        )
    ],
)

pd_ratio_keys = cluster + ["model", "engine"]
pd_capacity = tuple(
    agg("sum", pd_ratio_keys, fleet((*hardware, mode, f'deployment_mode="{role}"')))
    for role in ("prefill", "decode")
)
set_targets(46, [(ratio(*pd_capacity), geography_legend + " / {{model}} / {{engine}}")])

# Query-result variables can normalize the model_name of engine-only scrapes.
variables = {v["name"]: v for v in dash["templating"]["list"]}
model_var = variables["model"]
families = (
    "aibrix_perf_requests_(arrived|completed)_total|aibrix_perf_(tokens|routed_output_tokens)_total|"
    "aibrix_gateway_(backend_ready|ready_replicas|backend_gpu_devices)|"
    "aibrix:gateway_(ready_replicas:(max|avg.*)|ready_gpu_devices:(sum|avg.*)|gpu_utilization:count.*)|"
    "aibrix:perf_(requests_(arrived|completed|completed_by_route)|tokens|routed_output_tokens|pd_.*):rate.*|"
    "aibrix:perf_(engine_.*|concurrency_engine_throughput_.*):avg.*|"
    "aibrix:perf_(ttft|tpot|engine_queue_wait)_ms:(p(50|95|99)_.*|observations.*)|"
    "aibrix:perf_.*_count:rate.*"
)
engine_names = "vllm:(kv_cache_usage_perc|num_requests_running|num_requests_waiting|request_time_per_output_token_seconds_count|inter_token_latency_seconds_count)|sglang:(num_running_reqs|num_queue_reqs|token_usage|realtime_tokens_total)"
bucket_names = "vllm:(request_time_per_output_token_seconds_bucket|inter_token_latency_seconds_bucket)|sglang:queue_time_seconds_bucket|aibrix:perf_.*_bucket:rate.*"
metric_selector = f'__name__=~"{families}"'
engine_selector = select(
    "", (f'__name__=~"{engine_names}"', 'model_name!=""', *clusters)
)
engine_hist = select(
    "", (f'__name__=~"{bucket_names}"', 'le="+Inf"', 'model_name!=""', *clusters)
)
lookback = macro("__range")
model_selector = select("", (metric_selector, 'model!=""', *clusters))
recorded_hist = select(
    "", (f'__name__=~"{bucket_names}"', 'model!=""', 'le="+Inf"', *clusters)
)
engine_models = f"group by (model_name) (last_over_time({engine_selector}[{lookback}]) or last_over_time({engine_hist}[{lookback}]))"
rename = f'label_replace({engine_models}, "model", "$1", "model_name", "(.+)")'
discovery = f"query_result(group by (model) (last_over_time({model_selector}[{lookback}]) or last_over_time({recorded_hist}[{lookback}]) or {rename}))"
model_var["definition"] = model_var["query"]["query"] = discovery
model_var["regex"] = '/model="([^"]+)"/'
cluster_var = variables["cluster"]
geo_selector = f'__name__=~"{families}|{engine_names}|{bucket_names}"'
cluster_query = f"label_values({select('', (geo_selector,))}, cluster)"
cluster_var["definition"] = cluster_var["query"]["query"] = cluster_query
for idx, label in enumerate(cluster[1:], 1):
    variable = copy.deepcopy(cluster_var)
    query = f"label_values({select('', (geo_selector, *clusters[:idx]))}, {label})"
    variable.update(
        name=label,
        label=label.upper() if label == "vdc" else label.title(),
        definition=query,
    )
    variable["query"]["query"] = query
    dash["templating"]["list"].insert(idx + 1, variable)
for label, filters in (
    ("serving_config", model),
    ("gpu_type", (*model, 'serving_config=~"$serving_config"')),
    ("engine", (*model, 'serving_config=~"$serving_config"', 'gpu_type=~"$gpu_type"')),
):
    variable = variables[label]
    query = f"label_values({select('', (f'__name__=~"{families}|{bucket_names}"', *filters))}, {label})"
    variable["definition"] = variable["query"]["query"] = query
step_var = copy.deepcopy(model_var)
step_query = 'query_result(label_replace(label_replace(label_replace(vector(1), "window", "$window", "__name__", ".*"), "step", "15s", "window", "^(1m|5m)$"), "step", "1m", "window", "^(15m|1h|6h|1d)$"))'
step_var.update(
    name="phase0_step",
    label="Raw counter stitching step",
    hide=2,
    multi=False,
    includeAll=False,
    definition=step_query,
    regex='/step="([^"]+)"/',
    current={"text": "15s", "value": "15s"},
    options=[],
)
step_var["query"]["query"] = step_query
dash["templating"]["list"].append(step_var)

for panel in panels.values():
    for target in panel.get("targets", []):
        expr = target["expr"]
        if 'cluster=~"$cluster"' in expr and 'region=~"$region"' not in expr:
            target["expr"] = expr.replace('cluster=~"$cluster"', ", ".join(clusters))
            for pattern in ("by (cluster,", "by (cluster)"):
                replacement = (
                    "by (" + names(cluster) + ("," if pattern.endswith(",") else ")")
                )
                target["expr"] = target["expr"].replace(pattern, replacement)

# Extra vertical room keeps the 24-row grid legible on the dashboard.
height = heat["gridPos"]["h"]
heat["gridPos"]["h"] = 19
for panel in panels.values():
    if panel["gridPos"]["y"] > heat["gridPos"]["y"]:
        panel["gridPos"]["y"] += 19 - height

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Generate the Phase 0 Grafana dashboard"
    )
    parser.add_argument(
        "--check", action="store_true", help="Verify the checked-in dashboard"
    )
    args = parser.parse_args()
    generated = json.dumps(dash, indent=2, ensure_ascii=True) + "\n"
    if args.check:
        if path.read_text() != generated:
            raise SystemExit(f"{path} differs from the generated dashboard")
    else:
        path.write_text(generated)
