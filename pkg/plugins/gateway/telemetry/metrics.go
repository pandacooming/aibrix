/*
Copyright 2026 The Aibrix Team.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package telemetry

import (
	"errors"
	"maps"
	"math"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"k8s.io/klog/v2"
)

const (
	routeStateRouted   = "routed"
	routeStateUnrouted = "unrouted"
)

var (
	// l5Labels is the bounded 5-label tuple shared by Phase 0 latency histograms,
	// matching aibrix_gateway_ready_replicas and keeping histogram cardinality
	// independent of LoRA adapter count.
	l5Labels = []string{"model", "serving_config", "gpu_type", "engine", "deployment_mode"}

	// l6Labels extends l5Labels with lora_adapter for low-cost counter metrics.
	// High-cardinality identifiers (request_id, pod, namespace, configFingerprint)
	// are deliberately excluded. On request metrics deployment_mode is "aggregated"
	// or "disaggregated" (a PD request spans prefill+decode roles), whereas
	// aibrix_gateway_ready_replicas emits per-role "aggregated", "prefill",
	// "decode", or "encode": aggregated joins on all shared labels directly, and PD
	// completion metrics join to decode capacity by relabeling decode to
	// disaggregated. The prefill and encode pools have their own capacity.
	//
	// For routed disaggregated PD completions, serving_config, gpu_type, and engine
	// reflect the decode pod (ctx.TargetPod()); prefill failures before SetTargetPod
	// record serving_config="unattributed", gpu_type="unknown",
	// deployment_mode="disaggregated", and engine from ctx.Engine when set (else
	// "unknown").
	l6Labels = []string{"model", "lora_adapter", "serving_config", "gpu_type", "engine", "deployment_mode"}

	l5SourceLabels            = append(append([]string{}, l5Labels...), "source")
	l5SourceConcurrencyLabels = append(append([]string{}, l5SourceLabels...), "concurrency_bucket")
	completionLabels          = append(append([]string{}, l6Labels...), "status", "route_state")
	l6TokenTypeLabels         = append(append([]string{}, l6Labels...), "token_type")
	l5TokenTypeLabels         = append(append([]string{}, l5Labels...), "token_type")

	// Mergeable distributions cover short generations through long-context
	// prompts. Keep the bucket labels independent of LoRA adapter count.
	requestSizeBuckets = []float64{
		0, 1, 8, 32, 128, 256, 512, 1024, 2048, 4096, 8192,
		16384, 32768, 65536, 131072, 262144, 1048576,
	}

	// queueWaitBucketsMs covers 5ms to 60s queue waits with 8 finite bounds.
	queueWaitBucketsMs = []float64{
		5, 20, 75, 250, 1000, 4000, 15000, 60000,
	}
	// Keep the original bounds compatible with gateways built before the
	// extended-tail histograms. The dashboard can merge their common buckets.
	e2eBucketsMs = []float64{
		100, 500, 1500, 4000, 10000, 25000, 60000, 150000,
	}
	// ttftBucketsMs covers 25ms to 35s TTFT durations with 8 finite bounds.
	ttftBucketsMs = []float64{
		25, 75, 200, 500, 1500, 4000, 12000, 35000,
	}
	// tpotBucketsMs covers 2ms to 400ms per-token decode latencies with 8
	// log-spaced bounds.
	tpotBucketsMs = []float64{
		2, 5, 10, 20, 40, 80, 160, 400,
	}
	// prefillBucketsMs covers 10ms to 20s prefill compute durations.
	prefillBucketsMs = []float64{
		10, 25, 75, 200, 600, 2000, 6000, 20000,
	}
	generationBucketsMs = []float64{
		50, 200, 750, 2500, 8000, 25000, 60000, 150000,
	}
	e2eExtendedBucketsMs        = append(append([]float64(nil), e2eBucketsMs...), 300000, 600000)
	generationExtendedBucketsMs = append(append([]float64(nil), generationBucketsMs...), 300000, 600000)
)

// concurrencyBucket maps total in-flight request concurrency on the target
// replica into 7 bounded coarse buckets for Graph 4 concurrency curves.
func concurrencyBucket(running int64) string {
	switch {
	case running <= 4:
		return "<=4"
	case running <= 8:
		return "5-8"
	case running <= 16:
		return "9-16"
	case running <= 32:
		return "17-32"
	case running <= 64:
		return "33-64"
	case running <= 128:
		return "65-128"
	default:
		return "129+"
	}
}

type perfMetrics struct {
	registerer prometheus.Registerer
	owned      []prometheus.Collector

	requestsArrived    *prometheus.CounterVec
	requestsCompleted  *prometheus.CounterVec
	tokensTotal        *prometheus.CounterVec
	routedOutputTokens *prometheus.CounterVec
	tokenUsage         *prometheus.HistogramVec

	gatewayE2EMs   *tailHistogramVec
	gatewayQueueMs *prometheus.HistogramVec
	ttftMs         *prometheus.HistogramVec
	tpotMs         *prometheus.HistogramVec
	engineQueueMs  *prometheus.HistogramVec
	prefillMs      *prometheus.HistogramVec
	generationMs   *tailHistogramVec
	pairedTPOT     *pairedTPOTCollector

	concurrencyTTFTMsSum  *prometheus.CounterVec
	concurrencyTTFTCount  *prometheus.CounterVec
	concurrencyTPOTMsSum  *prometheus.CounterVec
	concurrencyTPOTCount  *prometheus.CounterVec
	concurrencyRunningSum *prometheus.CounterVec

	fieldObservation *prometheus.CounterVec
	droppedRecords   *prometheus.CounterVec
}

func newPerfMetrics(reg prometheus.Registerer) *perfMetrics {
	m := &perfMetrics{
		registerer: reg,
		requestsArrived: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_requests_arrived_total",
			Help: "Total requests arriving at the gateway with a resolved model, labeled by base model and LoRA adapter.",
		}, []string{"model", "lora_adapter"}),
		requestsCompleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_requests_completed_total",
			Help: "Total completed requests by serving labels, completion status, and whether a target pod was selected.",
		}, completionLabels),
		tokensTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_tokens_total",
			Help: "Total observed tokens by type (input, output, cached_input, computed_input, input_with_cache_metrics) for successful completions.",
		}, l6TokenTypeLabels),
		routedOutputTokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_routed_output_tokens_total",
			Help: "Total output tokens of successful completions with a selected backend pod.",
		}, l5Labels),
		tokenUsage: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "aibrix_perf_request_usage_tokens",
			Help:    "Token counts for successful completions reporting input or output usage, including reported zero values.",
			Buckets: requestSizeBuckets,
		}, l5TokenTypeLabels),

		gatewayE2EMs: newTailHistogramVec(prometheus.HistogramOpts{
			Name:    "aibrix_perf_gateway_e2e_ms",
			Help:    "End-to-end gateway request duration from request-header arrival to completion for successful requests in milliseconds.",
			Buckets: e2eBucketsMs,
		}, prometheus.HistogramOpts{
			Name:    "aibrix_perf_gateway_e2e_extended_ms",
			Help:    "Successful request duration from request headers to completion in milliseconds, with 300s and 600s tail bounds.",
			Buckets: e2eExtendedBucketsMs,
		}),
		gatewayQueueMs: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "aibrix_perf_gateway_queue_wait_ms",
			Help:    "Gateway admission queue waiting time in milliseconds across all queued requests (including failed or cancelled waits).",
			Buckets: queueWaitBucketsMs,
		}, l5Labels),
		ttftMs: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "aibrix_perf_ttft_ms",
			Help:    "Time to first token in milliseconds for successful generative requests, labeled by provenance source.",
			Buckets: ttftBucketsMs,
		}, l5SourceLabels),
		tpotMs: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "aibrix_perf_tpot_ms",
			Help:    "Time per output token (inter-token latency) in milliseconds for successful generative requests, labeled by provenance source.",
			Buckets: tpotBucketsMs,
		}, l5SourceLabels),
		engineQueueMs: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "aibrix_perf_engine_queue_wait_ms",
			Help:    "Engine scheduler queue waiting time in milliseconds reported by engine-native per-request metrics (non-disaggregated requests).",
			Buckets: queueWaitBucketsMs,
		}, l5Labels),
		prefillMs: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "aibrix_perf_prefill_ms",
			Help:    "Engine prefill compute duration in milliseconds reported by engine-native per-request metrics (excluding queue wait; non-disaggregated requests).",
			Buckets: prefillBucketsMs,
		}, l5Labels),
		generationMs: newTailHistogramVec(prometheus.HistogramOpts{
			Name:    "aibrix_perf_generation_ms",
			Help:    "Engine decode generation duration in milliseconds reported by engine-native per-request metrics for successful generative requests.",
			Buckets: generationBucketsMs,
		}, prometheus.HistogramOpts{
			Name:    "aibrix_perf_generation_extended_ms",
			Help:    "Engine decode generation duration in milliseconds, with 300s and 600s tail bounds.",
			Buckets: generationExtendedBucketsMs,
		}),
		pairedTPOT: newPairedTPOTCollector(),

		concurrencyTTFTMsSum: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_concurrency_ttft_ms_sum",
			Help: "Sum of observed TTFT in milliseconds grouped by target-replica dispatch concurrency bucket and provenance source.",
		}, l5SourceConcurrencyLabels),
		concurrencyTTFTCount: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_concurrency_ttft_count",
			Help: "Count of TTFT observations grouped by target-replica dispatch concurrency bucket and provenance source.",
		}, l5SourceConcurrencyLabels),
		concurrencyTPOTMsSum: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_concurrency_tpot_ms_sum",
			Help: "Sum of observed TPOT in milliseconds grouped by target-replica midpoint decode concurrency bucket and provenance source.",
		}, l5SourceConcurrencyLabels),
		concurrencyTPOTCount: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_concurrency_tpot_count",
			Help: "Count of TPOT observations grouped by target-replica midpoint decode concurrency bucket and provenance source.",
		}, l5SourceConcurrencyLabels),
		concurrencyRunningSum: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_concurrency_running_sum",
			Help: "Sum of midpoint gateway-tracked in-flight requests on the target replica across TPOT observations, including requests not yet decoding.",
		}, l5SourceConcurrencyLabels),

		fieldObservation: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_field_observation_total",
			Help: "Per-field observation quality outcomes (observed, missing, invalid, or ineligible) for data coverage monitoring.",
		}, []string{"model", "field", "source", "status"}),
		droppedRecords: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aibrix_perf_collector_dropped_records_total",
			Help: "Total sampled performance records dropped by the non-blocking async sink, labeled by reason.",
		}, []string{"reason"}),
	}

	m.requestsArrived = registerMetricVec(m, m.requestsArrived)
	m.requestsCompleted = registerMetricVec(m, m.requestsCompleted)
	m.tokensTotal = registerMetricVec(m, m.tokensTotal)
	m.routedOutputTokens = registerMetricVec(m, m.routedOutputTokens)
	m.tokenUsage = registerMetricVec(m, m.tokenUsage)

	m.gatewayE2EMs = registerMetricVec(m, m.gatewayE2EMs)
	m.gatewayQueueMs = registerMetricVec(m, m.gatewayQueueMs)
	m.ttftMs = registerMetricVec(m, m.ttftMs)
	m.tpotMs = registerMetricVec(m, m.tpotMs)
	m.engineQueueMs = registerMetricVec(m, m.engineQueueMs)
	m.prefillMs = registerMetricVec(m, m.prefillMs)
	m.generationMs = registerMetricVec(m, m.generationMs)
	m.pairedTPOT = registerMetricVec(m, m.pairedTPOT)

	m.concurrencyTTFTMsSum = registerMetricVec(m, m.concurrencyTTFTMsSum)
	m.concurrencyTTFTCount = registerMetricVec(m, m.concurrencyTTFTCount)
	m.concurrencyTPOTMsSum = registerMetricVec(m, m.concurrencyTPOTMsSum)
	m.concurrencyTPOTCount = registerMetricVec(m, m.concurrencyTPOTCount)
	m.concurrencyRunningSum = registerMetricVec(m, m.concurrencyRunningSum)

	m.fieldObservation = registerMetricVec(m, m.fieldObservation)
	m.droppedRecords = registerMetricVec(m, m.droppedRecords)

	return m
}

// tailHistogramVec exposes the original and extended classic histograms from
// one observation and one scrape snapshot, including during a rolling upgrade.
type tailHistogramVec struct {
	*prometheus.HistogramVec
	legacy, extended *prometheus.Desc
	legacyBounds     []float64
}

func newTailHistogramVec(legacy, extended prometheus.HistogramOpts) *tailHistogramVec {
	return &tailHistogramVec{
		HistogramVec: prometheus.NewHistogramVec(extended, l5Labels),
		legacy:       prometheus.NewDesc(legacy.Name, legacy.Help, l5Labels, nil),
		extended:     prometheus.NewDesc(extended.Name, extended.Help, l5Labels, nil),
		legacyBounds: legacy.Buckets,
	}
}

func (h *tailHistogramVec) Describe(ch chan<- *prometheus.Desc) {
	ch <- h.legacy
	ch <- h.extended
}

func (h *tailHistogramVec) Collect(ch chan<- prometheus.Metric) {
	metrics := make(chan prometheus.Metric)
	go func() {
		defer close(metrics)
		h.HistogramVec.Collect(metrics)
	}()
	for metric := range metrics {
		var snapshot dto.Metric
		if err := metric.Write(&snapshot); err != nil {
			ch <- prometheus.NewInvalidMetric(h.extended, err)
			continue
		}
		labelByName := make(map[string]string, len(l5Labels))
		for _, label := range snapshot.Label {
			labelByName[label.GetName()] = label.GetValue()
		}
		labels := make([]string, len(l5Labels))
		for i, name := range l5Labels {
			labels[i] = labelByName[name]
		}

		histogram := snapshot.GetHistogram()
		all := make(map[float64]uint64, len(histogram.Bucket))
		for _, bucket := range histogram.Bucket {
			all[bucket.GetUpperBound()] = bucket.GetCumulativeCount()
		}
		common := make(map[float64]uint64, len(h.legacyBounds))
		for _, bound := range h.legacyBounds {
			common[bound] = all[bound]
		}
		ch <- prometheus.MustNewConstHistogramWithCreatedTimestamp(h.legacy,
			histogram.GetSampleCount(), histogram.GetSampleSum(), common,
			histogram.GetCreatedTimestamp().AsTime(), labels...)
		ch <- prometheus.MustNewConstHistogramWithCreatedTimestamp(h.extended,
			histogram.GetSampleCount(), histogram.GetSampleSum(), all,
			histogram.GetCreatedTimestamp().AsTime(), labels...)
	}
}

type pairedTPOTStats struct {
	gateway, native, relativeError float64
	count                          uint64
}

// Publish the two totals and error from one snapshot. A scrape cannot
// observe one side of a pair before the other side has been recorded.
type pairedTPOTCollector struct {
	mu          sync.Mutex
	stats       map[[5]string]pairedTPOTStats
	totals      *prometheus.Desc
	errorMetric *prometheus.Desc
}

func newPairedTPOTCollector() *pairedTPOTCollector {
	return &pairedTPOTCollector{
		stats: make(map[[5]string]pairedTPOTStats),
		totals: prometheus.NewDesc("aibrix_perf_paired_tpot_ms_total",
			"Sum of TPOT in milliseconds on requests with both observations and positive engine-native TPOT.",
			l5SourceLabels, nil),
		errorMetric: prometheus.NewDesc("aibrix_perf_paired_tpot_relative_error",
			"Absolute relative error of gateway-observed TPOT for the same requests (fraction).", l5Labels, nil),
	}
}

func (c *pairedTPOTCollector) observe(labels [5]string, gateway, native float64) {
	relativeError := math.Abs(gateway-native) / native
	if math.IsInf(relativeError, 0) || math.IsNaN(relativeError) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	stats := c.stats[labels]
	stats.gateway += gateway
	stats.native += native
	stats.relativeError += relativeError
	stats.count++
	c.stats[labels] = stats
}

func (c *pairedTPOTCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.totals
	ch <- c.errorMetric
}

func (c *pairedTPOTCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	stats := maps.Clone(c.stats)
	c.mu.Unlock()
	for labels, pair := range stats {
		ch <- prometheus.MustNewConstMetric(c.totals, prometheus.CounterValue, pair.gateway, append(labels[:], sourceGatewayObserved)...)
		ch <- prometheus.MustNewConstMetric(c.totals, prometheus.CounterValue, pair.native, append(labels[:], sourceEngineNative)...)
		ch <- prometheus.MustNewConstSummary(c.errorMetric, pair.count, pair.relativeError, nil, labels[:]...)
	}
}

// registerMetricVec registers c on m.registerer and records ownership on m.
// Single-owner-per-Registerer is assumed: on AlreadyRegisteredError, the
// existing collector is adopted without adding it to m.owned.
func registerMetricVec[T prometheus.Collector](m *perfMetrics, c T) T {
	if err := m.registerer.Register(c); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			if existing, ok := already.ExistingCollector.(T); ok {
				return existing
			}
		}
		klog.ErrorS(err, "failed to register performance telemetry metric")
		return c
	}
	m.owned = append(m.owned, c)
	return c
}

func (m *perfMetrics) unregister() {
	if m == nil || m.registerer == nil {
		return
	}
	for _, c := range m.owned {
		m.registerer.Unregister(c)
	}
	m.owned = nil
}
