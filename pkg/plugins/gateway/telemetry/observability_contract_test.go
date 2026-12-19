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
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"
)

type prometheusRuleFile struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name      string            `json:"name"`
		Namespace string            `json:"namespace"`
		Labels    map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		Groups []struct {
			Name     string `json:"name"`
			Interval string `json:"interval"`
			Rules    []struct {
				Record string `json:"record"`
				Expr   string `json:"expr"`
			} `json:"rules"`
		} `json:"groups"`
	} `json:"spec"`
}

type grafanaPanel struct {
	ID      int    `json:"id"`
	Title   string `json:"title"`
	Type    string `json:"type"`
	GridPos struct {
		H int `json:"h"`
		W int `json:"w"`
		X int `json:"x"`
		Y int `json:"y"`
	} `json:"gridPos"`
	Datasource *struct {
		Type string `json:"type"`
		UID  string `json:"uid"`
	} `json:"datasource"`
	Targets []struct {
		Datasource *struct {
			Type string `json:"type"`
			UID  string `json:"uid"`
		} `json:"datasource"`
		Expr         string `json:"expr"`
		LegendFormat string `json:"legendFormat"`
		RefID        string `json:"refId"`
	} `json:"targets"`
	Panels []grafanaPanel `json:"panels"`
}

type grafanaDashboardFile struct {
	UID           string `json:"uid"`
	Title         string `json:"title"`
	SchemaVersion int    `json:"schemaVersion"`
	Inputs        []struct {
		Name     string `json:"name"`
		PluginID string `json:"pluginId"`
	} `json:"__inputs"`
	Templating struct {
		List []struct {
			Name       string `json:"name"`
			Type       string `json:"type"`
			Definition string `json:"definition"`
			Datasource *struct {
				Type string `json:"type"`
				UID  string `json:"uid"`
			} `json:"datasource"`
			Query json.RawMessage `json:"query"`
		} `json:"list"`
	} `json:"templating"`
	Panels []grafanaPanel `json:"panels"`
}

// exportedPhase0Metrics returns the exact map of raw Prometheus metric names
// (including histogram _bucket/_sum/_count series) to their allowed label set.
func exportedPhase0Metrics(t *testing.T) map[string]map[string]struct{} {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	m := newPerfMetrics(reg)
	t.Cleanup(m.unregister)

	toSet := func(labels []string) map[string]struct{} {
		s := make(map[string]struct{}, len(labels))
		for _, l := range labels {
			s[l] = struct{}{}
		}
		return s
	}

	allowed := map[string]map[string]struct{}{
		"aibrix_gateway_ready_replicas":      toSet(l5Labels),
		"aibrix_gateway_backend_ready":       toSet(append(append([]string{}, l5Labels...), "backend_namespace", "backend_pod", "backend_uid")),
		"aibrix_gateway_backend_gpu_devices": toSet(append(append([]string{}, l5Labels...), "backend_namespace", "backend_pod", "backend_uid")),
		"aibrix_gateway_capacity_reporting":  toSet(nil),
	}
	nameRe := regexp.MustCompile(`fqName: "([^"]+)"`)
	varLabelsRe := regexp.MustCompile(`variableLabels: \{([^}]*)\}`)
	for _, col := range m.owned {
		ch := make(chan *prometheus.Desc, 16)
		col.Describe(ch)
		close(ch)
		for desc := range ch {
			ds := desc.String()
			match := nameRe.FindStringSubmatch(ds)
			require.Len(t, match, 2, "failed to extract fqName from %s", ds)
			fq := match[1]

			var labels []string
			if lm := varLabelsRe.FindStringSubmatch(ds); len(lm) == 2 && strings.TrimSpace(lm[1]) != "" {
				for _, part := range strings.Split(lm[1], ",") {
					if l := strings.TrimSpace(part); l != "" {
						labels = append(labels, l)
					}
				}
			}
			allowed[fq] = toSet(labels)
			_, isHist := col.(*prometheus.HistogramVec)
			_, isTail := col.(*tailHistogramVec)
			if isHist || isTail {
				bucketLabels := append(append([]string{}, labels...), "le")
				allowed[fq+"_bucket"] = toSet(bucketLabels)
				allowed[fq+"_sum"] = toSet(labels)
				allowed[fq+"_count"] = toSet(labels)
			}
			_, isSummary := col.(*prometheus.SummaryVec)
			if isSummary || fq == "aibrix_perf_paired_tpot_relative_error" {
				allowed[fq+"_sum"] = toSet(labels)
				allowed[fq+"_count"] = toSet(labels)
			}
		}
	}
	return allowed
}

func assertBalancedDelimiters(t *testing.T, contextName, expr string) {
	t.Helper()
	var stack []rune
	inQuote := false
	escaped := false
	for _, r := range expr {
		if inQuote {
			if escaped {
				escaped = false
				continue
			}
			if r == '\\' {
				escaped = true
				continue
			}
			if r == '"' {
				inQuote = false
			}
			continue
		}
		switch r {
		case '"':
			inQuote = true
		case '(', '[', '{':
			stack = append(stack, r)
		case ')', ']', '}':
			require.NotEmpty(t, stack, "%s: unexpected closing %q in %q", contextName, r, expr)
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			want := map[rune]rune{'(': ')', '[': ']', '{': '}'}[top]
			require.Equal(t, want, r, "%s: mismatched %q vs %q in %q", contextName, top, r, expr)
		}
	}
	require.False(t, inQuote, "%s: unclosed string literal in %q", contextName, expr)
	require.Empty(t, stack, "%s: unclosed delimiter(s) %q in %q", contextName, string(stack), expr)
}

var (
	promQLString         = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)
	rawMetricSelectorRe  = regexp.MustCompile(`\b(aibrix_perf_[a-z0-9_]+|aibrix_gateway_[a-z0-9_]+)(?:\s*\{([^}]*)\})?`)
	selectorLabelKeyRe   = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:=|!=|=~|!~)`)
	capacityProjectionRe = regexp.MustCompile(`\b(max|group)\s+by\s*\(([^)]+)\)\s*\(\s*(?:\(\s*)?(count_over_time\s*\(\s*)?(aibrix_gateway_ready_replicas|aibrix_gateway_backend_ready)\b`)
	capacityTimestampRe  = regexp.MustCompile(`timestamp\(\s*aibrix_gateway_backend_ready\b`)
	histQuantileByRe     = regexp.MustCompile(`histogram_quantile\s*\([^,]+,\s*sum\s+by\s*\(([^)]+)\)`)
	histogramBucketRule  = regexp.MustCompile(`^aibrix:perf_[a-z0-9_]+_bucket:(?:legacy_|extended_)?rate(?:1m|5m|1h|1d)$`)
	bucketAggregationBy  = regexp.MustCompile(`\b(?:sum|max)\s+by\s*\(([^)]+)\)`)
)

func assertMetricSelectorsValid(t *testing.T, contextName, expr string, exported map[string]map[string]struct{}) {
	t.Helper()
	unquoted := promQLString.ReplaceAllString(expr, `""`)
	for _, match := range rawMetricSelectorRe.FindAllStringSubmatch(unquoted, -1) {
		metric := match[1]
		validLabels, ok := exported[metric]
		require.True(t, ok, "%s references unknown Phase 0 metric %q", contextName, metric)
		if sel := strings.TrimSpace(match[2]); sel != "" {
			for _, lm := range selectorLabelKeyRe.FindAllStringSubmatch(sel, -1) {
				labelKey := lm[1]
				switch labelKey {
				case "cluster", "region", "vdc", "instance", "job", "__name__", "service", "endpoint", "aibrix_phase0_scrape", "prometheus", "prometheus_replica", "__replica__", "__tenant_id__":
					continue // Prometheus supplies these labels outside the collector.
				}
				_, ok := validLabels[labelKey]
				require.True(t, ok, "%s uses unknown label %q on metric %q", contextName, labelKey, metric)
			}
		}
	}
}

// assertReadyReplicasDedup checks the union by backend and the legacy fallback.
func assertReadyReplicasDedup(t *testing.T, contextName, expr string) {
	t.Helper()
	// Freshness/election timestamps preserve scrape labels for observation
	// selection. Count the gauge projections separately from those lookups.
	backendRefs := strings.Count(expr, "aibrix_gateway_backend_ready") - len(capacityTimestampRe.FindAllString(expr, -1))
	hasLegacyFallback := strings.Contains(expr, `"capacity_source", "legacy"`)
	if backendRefs == 0 && !hasLegacyFallback {
		// The reporting and scrape-selection queries use presence or sample
		// counts from the legacy gauge. They do not aggregate backend counts.
		return
	}
	matches := capacityProjectionRe.FindAllStringSubmatch(expr, -1)
	var backends, legacy int
	for _, m := range matches {
		metric := m[4]
		if metric == "aibrix_gateway_backend_ready" {
			backends++
		}
		if m[3] != "" && m[1] == "max" {
			// Scrape election counts samples to choose a target stream.
			continue
		}
		got := make(map[string]struct{})
		for _, part := range strings.Split(m[2], ",") {
			if l := strings.TrimSpace(part); l != "" {
				got[l] = struct{}{}
			}
		}
		expected := append([]string{"cluster", "region", "vdc"}, l5Labels...)
		_, hasSource := got["prometheus"]
		_, hasPod := got["backend_uid"]
		sourcePresence := m[1] == "group" && hasSource && !hasPod
		if metric == "aibrix_gateway_backend_ready" {
			if !sourcePresence {
				expected = append(expected, "backend_namespace", "backend_pod", "backend_uid")
			}
		} else if !sourcePresence {
			require.Equal(t, "max", m[1], "%s must preserve the legacy gauge's numeric count", contextName)
			legacy++
		}
		if sourcePresence {
			// Source coverage is a presence check, not a sum of backend counts.
			expected = append(expected, "prometheus")
		}
		for _, want := range expected {
			_, ok := got[want]
			require.True(t, ok, "%s: %s by (%s) on %s must preserve label %q", contextName, m[1], m[2], metric, want)
		}
	}
	require.Equal(t, backendRefs, backends, "%s must project backend readiness with Pod identity or explicit source coverage", contextName)
	if hasLegacyFallback {
		require.Positive(t, legacy, "%s must aggregate the legacy capacity by serving pool", contextName)
	}
}

func assertHistogramQuantilesKeepLe(t *testing.T, contextName, expr string) {
	t.Helper()
	for _, m := range histQuantileByRe.FindAllStringSubmatch(expr, -1) {
		foundLe := false
		for _, part := range strings.Split(m[1], ",") {
			if strings.TrimSpace(part) == "le" {
				foundLe = true
				break
			}
		}
		require.True(t, foundLe, "%s: histogram_quantile sum by (%s) must preserve le", contextName, m[1])
	}
}

// The quantile can consume a named recording rule instead of an inline sum.
// Check each upstream bucket projection, including the per-target deduplication.
func assertHistogramBucketRuleKeepsLe(t *testing.T, name, expr string) {
	t.Helper()
	canonical := strings.HasPrefix(name, "aibrix:gateway_counter_") || strings.HasPrefix(name, "aibrix:engine_counter_")
	if !histogramBucketRule.MatchString(name) && !(canonical && strings.HasSuffix(name, "_bucket")) {
		return
	}
	aggregations := bucketAggregationBy.FindAllStringSubmatchIndex(expr, -1)
	require.NotEmpty(t, aggregations, "%s must aggregate classic histogram buckets", name)
	for i, group := range aggregations {
		end := len(expr)
		if i+1 < len(aggregations) {
			end = aggregations[i+1][0]
		}
		// The output must carry le, as must projections of the bucket
		// rates. Source election and metadata joins aggregate other labels.
		if i > 0 && !strings.Contains(expr[group[1]:end], "rate(") {
			continue
		}
		labels := expr[group[2]:group[3]]
		found := false
		for _, label := range strings.Split(labels, ",") {
			found = found || strings.TrimSpace(label) == "le"
		}
		require.True(t, found, "%s: upstream bucket aggregation (%s) dropped le", name, labels)
	}
}

func TestPhase0ObservabilityContracts(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	require.NoError(t, err)

	t.Run("ServiceMonitor preserves the scrape used before Phase 0", func(t *testing.T) {
		path := filepath.Join(repoRoot, "observability", "monitor", "service_monitor_gateway_plugin.yaml")
		data, err := os.ReadFile(path)
		require.NoError(t, err)

		var monitor struct {
			Spec struct {
				Endpoints []struct {
					Relabelings []struct {
						TargetLabel string `json:"targetLabel"`
					} `json:"relabelings"`
				} `json:"endpoints"`
			} `json:"spec"`
		}
		require.NoError(t, yaml.Unmarshal(data, &monitor))
		require.NotEmpty(t, monitor.Spec.Endpoints)
		for _, endpoint := range monitor.Spec.Endpoints {
			for _, relabel := range endpoint.Relabelings {
				require.NotEqual(t, "aibrix_phase0_scrape", relabel.TargetLabel,
					"adding the priority label splits a continuous gateway counter during upgrades")
			}
		}
	})

	exported := exportedPhase0Metrics(t)
	recordedRuleRe := regexp.MustCompile(`\baibrix:[a-z0-9_:]+\b`)
	grafanaVarRe := regexp.MustCompile(`\$\{?([a-zA-Z_][a-zA-Z0-9_]*)`)

	// 1. Validate observability/monitor/prometheus_rules_phase0.yaml
	rulesPath := filepath.Join(repoRoot, "observability", "monitor", "prometheus_rules_phase0.yaml")
	rawRules, err := os.ReadFile(rulesPath)
	require.NoError(t, err)

	var rf prometheusRuleFile
	require.NoError(t, yaml.Unmarshal(rawRules, &rf))
	require.Equal(t, "monitoring.coreos.com/v1", rf.APIVersion)
	require.Equal(t, "PrometheusRule", rf.Kind)
	require.Equal(t, "aibrix-system", rf.Metadata.Namespace)
	require.NotEmpty(t, rf.Spec.Groups)

	definedRules := make(map[string]struct{})
	seenRuleNames := make(map[string]struct{})
	for _, g := range rf.Spec.Groups {
		require.NotEmpty(t, g.Name)
		require.NotEmpty(t, g.Interval)
		require.NotEmpty(t, g.Rules)
		for _, r := range g.Rules {
			require.NotEmpty(t, r.Record, "group %s has empty record name", g.Name)
			require.True(t, strings.HasPrefix(r.Record, "aibrix:"), "record %q should use aibrix: prefix", r.Record)
			_, dup := seenRuleNames[r.Record]
			require.False(t, dup, "duplicate recording rule %q", r.Record)
			seenRuleNames[r.Record] = struct{}{}

			require.NotEmpty(t, strings.TrimSpace(r.Expr), "rule %q has empty expr", r.Record)
			assertBalancedDelimiters(t, r.Record, r.Expr)
			assertMetricSelectorsValid(t, r.Record, r.Expr, exported)
			assertReadyReplicasDedup(t, r.Record, r.Expr)
			assertHistogramQuantilesKeepLe(t, r.Record, r.Expr)
			assertHistogramBucketRuleKeepsLe(t, r.Record, r.Expr)

			for _, ref := range recordedRuleRe.FindAllString(r.Expr, -1) {
				_, ok := definedRules[ref]
				require.True(t, ok, "rule %q references undefined or out-of-order recording rule %q", r.Record, ref)
			}
			definedRules[r.Record] = struct{}{}
		}
	}

	// 2. Validate observability/grafana/AIBrix_Phase0_Performance_Baseline_Dashboard.json
	dashPath := filepath.Join(repoRoot, "observability", "grafana", "AIBrix_Phase0_Performance_Baseline_Dashboard.json")
	rawDash, err := os.ReadFile(dashPath)
	require.NoError(t, err)

	var dash grafanaDashboardFile
	require.NoError(t, json.Unmarshal(rawDash, &dash))
	require.Equal(t, "aibrix-phase0-performance-baseline", dash.UID)
	require.NotEmpty(t, dash.Title)
	require.GreaterOrEqual(t, dash.SchemaVersion, 39)
	require.NotEmpty(t, dash.Inputs)
	require.Equal(t, "DS_PROMETHEUS", dash.Inputs[0].Name)

	definedVars := make(map[string]struct{}, len(dash.Templating.List))
	for _, v := range dash.Templating.List {
		require.NotEmpty(t, v.Name)
		definedVars[v.Name] = struct{}{}
		if v.Type == "query" {
			require.NotNil(t, v.Datasource, "template variable %q missing datasource", v.Name)
			require.Equal(t, "${DS_PROMETHEUS}", v.Datasource.UID, "template variable %q must use ${DS_PROMETHEUS}", v.Name)
			assertBalancedDelimiters(t, "var:"+v.Name, v.Definition)
			assertMetricSelectorsValid(t, "var:"+v.Name, v.Definition, exported)

			var qObj struct {
				Query string `json:"query"`
			}
			require.NoError(t, json.Unmarshal(v.Query, &qObj), "template variable %q query must be an object", v.Name)
			require.Equal(t, v.Definition, qObj.Query, "template variable %q query.query must match definition", v.Name)
		}
	}

	seenIDs := make(map[int]struct{})
	type cell struct{ x, y int }
	chartCount := 0
	var validatePanels func(panels []grafanaPanel)
	validatePanels = func(panels []grafanaPanel) {
		occupied := make(map[cell]string)
		for _, p := range panels {
			require.Greater(t, p.ID, 0)
			_, dup := seenIDs[p.ID]
			require.False(t, dup, "duplicate Grafana panel id %d (%s)", p.ID, p.Title)
			seenIDs[p.ID] = struct{}{}
			require.NotEmpty(t, p.Title)

			require.GreaterOrEqual(t, p.GridPos.X, 0)
			require.Greater(t, p.GridPos.W, 0)
			require.LessOrEqual(t, p.GridPos.X+p.GridPos.W, 24, "panel %q exceeds 24-column Grafana grid", p.Title)
			require.Greater(t, p.GridPos.H, 0)
			for gx := p.GridPos.X; gx < p.GridPos.X+p.GridPos.W; gx++ {
				for gy := p.GridPos.Y; gy < p.GridPos.Y+p.GridPos.H; gy++ {
					if prev, clash := occupied[cell{gx, gy}]; clash {
						t.Fatalf("panel %q overlaps %q at grid (%d,%d)", p.Title, prev, gx, gy)
					}
					occupied[cell{gx, gy}] = p.Title
				}
			}

			if p.Type == "row" {
				// Collapsed rows nest child panels inside p.Panels with their own layout space.
				if len(p.Panels) > 0 {
					validatePanels(p.Panels)
				}
				continue
			}
			chartCount++
			require.NotNil(t, p.Datasource, "panel %q missing datasource", p.Title)
			require.Equal(t, "${DS_PROMETHEUS}", p.Datasource.UID, "panel %q must use ${DS_PROMETHEUS}", p.Title)
			require.NotEmpty(t, p.Targets, "panel %q has no PromQL targets", p.Title)

			seenRefs := make(map[string]struct{}, len(p.Targets))
			for _, tgt := range p.Targets {
				require.NotEmpty(t, tgt.RefID, "panel %q has target with empty refId", p.Title)
				_, dupRef := seenRefs[tgt.RefID]
				require.False(t, dupRef, "panel %q has duplicate target refId %q", p.Title, tgt.RefID)
				seenRefs[tgt.RefID] = struct{}{}

				require.NotNil(t, tgt.Datasource, "panel %q target %s missing datasource", p.Title, tgt.RefID)
				require.Equal(t, "${DS_PROMETHEUS}", tgt.Datasource.UID, "panel %q target %s must use ${DS_PROMETHEUS}", p.Title, tgt.RefID)
				require.NotEmpty(t, strings.TrimSpace(tgt.Expr), "panel %q target %s has empty expr", p.Title, tgt.RefID)

				ctx := p.Title + "/" + tgt.RefID
				liveExpr := strings.ReplaceAll(tgt.Expr, "${history:raw}", "aibrix")
				assertBalancedDelimiters(t, ctx, liveExpr)
				assertMetricSelectorsValid(t, ctx, liveExpr, exported)
				assertReadyReplicasDedup(t, ctx, liveExpr)
				assertHistogramQuantilesKeepLe(t, ctx, liveExpr)
				for _, vm := range grafanaVarRe.FindAllStringSubmatch(tgt.Expr, -1) {
					_, ok := definedVars[vm[1]]
					require.True(t, ok, "%s references undefined Grafana variable $%s", ctx, vm[1])
				}
			}
		}
	}
	validatePanels(dash.Panels)
	require.GreaterOrEqual(t, chartCount, 20, "expected full Phase 0 core + extended panels")
}
