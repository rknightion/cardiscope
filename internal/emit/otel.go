// SPDX-License-Identifier: Apache-2.0

package emit

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/rknightion/cardiscope/internal/rules"
)

// DefaultOTelProcessorName is the default OpenTelemetry Collector processor
// instance name suffix (filter/<name>, transform/<name>).
const DefaultOTelProcessorName = "cardiscope"

var otelProcessorNameRe = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`)

// OTelOptions configures OpenTelemetry Collector filter/transform processor YAML
// emission.
type OTelOptions struct {
	ProcessorName string // default "cardiscope"; validated against ^[a-zA-Z][a-zA-Z0-9_-]{0,63}$
}

// OTelResult carries the rendered OpenTelemetry Collector processors YAML
// fragment, the ordered processor keys to wire into
// service.pipelines.metrics.processors, and per-rule expressibility diagnostics.
type OTelResult struct {
	Content        string
	ProcessorNames []string
	Expressibility ExpressibilityReport
}

// ValidateOTelOptions fills defaults and validates every OTelOptions field.
func ValidateOTelOptions(opts OTelOptions) (OTelOptions, error) {
	resolved := opts
	if resolved.ProcessorName == "" {
		resolved.ProcessorName = DefaultOTelProcessorName
	}
	if !otelProcessorNameRe.MatchString(resolved.ProcessorName) {
		return OTelOptions{}, fmt.Errorf("%w: invalid processor_name", ErrInvalidOptions)
	}
	return resolved, nil
}

type otelItemKind uint8

const (
	otelKindFilter otelItemKind = iota + 1
	otelKindTransform
	otelKindOmitted
)

type otelContext uint8

const (
	otelCtxMetric otelContext = iota + 1
	otelCtxDatapoint
)

type otelItem struct {
	kind           otelItemKind
	ctx            otelContext
	step           rules.CompiledStep
	readLabel      string
	comment        string
	warningComment string
	exprs          []string
}

type otelStage struct {
	kind  otelItemKind
	items []otelItem
}

const (
	otelResLabelGuidance = `prometheusreceiver promotes job and instance to resource.attributes["service.name"] and resource.attributes["service.instance.id"]; adjust if targeting resource attributes.`
)

// EmitOTel validates opts and rs, translates enabled IR rules into
// OpenTelemetry Collector filter and transform processor YAML (error_mode:
// ignore) with read/write filter hoisting, staged processor numbering when
// rules genuinely interleave, confmap/YAML/OTTL escaping, and per-rule
// expressibility diagnostics.
func EmitOTel(rs rules.RuleSet, opts OTelOptions) (OTelResult, error) {
	resolved, err := ValidateOTelOptions(opts)
	if err != nil {
		return OTelResult{}, err
	}

	compiled, err := rules.Compile(rs)
	if err != nil {
		return OTelResult{}, err
	}

	steps := compiled.Steps()
	enabledRules := make([]*rules.Rule, 0, len(steps))
	for i := range rs.Rules {
		if rs.Rules[i].Enabled {
			enabledRules = append(enabledRules, &rs.Rules[i])
		}
	}

	diags := make([]ruleDiag, len(steps))
	items := make([]otelItem, 0, len(steps))
	var omitted []rules.CompiledStep

	for i, step := range steps {
		r := enabledRules[i]
		item, readLabels, targetLabels := translateOTelRule(r, step, &diags[i])
		if item.kind == otelKindOmitted {
			omitted = append(omitted, step)
			items = append(items, item)
			continue
		}

		// Record dependency warnings against any earlier omitted unsupported rule
		// whose mutations overlap this rule's read or target labels.
		var depOrders []int
		for _, om := range omitted {
			if omittedAffectsAny(om, readLabels, targetLabels) {
				depOrders = append(depOrders, om.RuleOrder)
			}
		}
		if len(depOrders) > 0 {
			var warnComment, guide string
			if len(depOrders) == 1 {
				warnComment = fmt.Sprintf("WARNING: depends on omitted rule %d", depOrders[0])
				guide = fmt.Sprintf("Depends on omitted upstream rule %d, which cannot be expressed in OTTL.", depOrders[0])
			} else {
				parts := make([]string, len(depOrders))
				for idx, ord := range depOrders {
					parts[idx] = strconv.Itoa(ord)
				}
				joined := strings.Join(parts, ", ")
				warnComment = fmt.Sprintf("WARNING: depends on omitted rules %s", joined)
				guide = fmt.Sprintf("Depends on omitted upstream rules %s, which cannot be expressed in OTTL.", joined)
			}
			item.warningComment = warnComment
			diags[i].addReason("warning", "depends_on_omitted_rule", guide)
		}

		items = append(items, item)
	}

	// Build expressibility report in original enabled-rule order.
	expItems := make([]RuleExpressibility, 0, len(steps))
	for i, step := range steps {
		d := &diags[i]
		status := d.status
		if status == "" {
			status = "exact"
		}
		reason := strings.Join(d.reasons, ",")
		if reason == "" {
			reason = status
		}
		expItems = append(expItems, RuleExpressibility{
			RuleID:   step.RuleID,
			Status:   status,
			Reason:   reason,
			Guidance: strings.Join(d.guidance, " "),
		})
	}

	hoisted := hoistOTelFilters(items)
	stages := groupOTelStages(hoisted)

	if len(stages) == 0 {
		procKey := "filter/" + resolved.ProcessorName
		var b strings.Builder
		writeOTelHeader(&b, []string{procKey})
		b.WriteString("processors:\n")
		b.WriteString("  ")
		b.WriteString(procKey)
		b.WriteString(":\n")
		b.WriteString("    error_mode: ignore\n")
		b.WriteString("    metric_conditions: []\n")
		return OTelResult{
			Content:        b.String(),
			ProcessorNames: []string{procKey},
			Expressibility: ExpressibilityReport{Items: expItems},
		}, nil
	}

	filterStages, transformStages := 0, 0
	for _, st := range stages {
		if st.kind == otelKindFilter {
			filterStages++
		} else {
			transformStages++
		}
	}
	needsNumbering := filterStages > 1 || transformStages > 1

	procNames := make([]string, len(stages))
	for i, st := range stages {
		prefix := "filter/"
		if st.kind == otelKindTransform {
			prefix = "transform/"
		}
		if needsNumbering {
			procNames[i] = fmt.Sprintf("%s%s_%d", prefix, resolved.ProcessorName, i+1)
		} else {
			procNames[i] = prefix + resolved.ProcessorName
		}
	}

	var b strings.Builder
	writeOTelHeader(&b, procNames)
	b.WriteString("processors:\n")
	for i, st := range stages {
		writeOTelStage(&b, procNames[i], st)
	}

	return OTelResult{
		Content:        b.String(),
		ProcessorNames: procNames,
		Expressibility: ExpressibilityReport{Items: expItems},
	}, nil
}

func translateOTelRule(r *rules.Rule, step rules.CompiledStep, diag *ruleDiag) (otelItem, []string, []string) {
	comment := sanitiseComment(step.Comment)
	base := otelItem{
		step:    step,
		comment: comment,
	}

	switch r.Kind {
	case rules.KindDropMetric:
		base.kind = otelKindFilter
		base.ctx = otelCtxMetric
		base.readLabel = rules.MetricNameLabel
		base.exprs = []string{ottlMetricPredicate(r.Metric, r.MatchType)}
		return base, []string{rules.MetricNameLabel}, nil

	case rules.KindKeepMetrics:
		sorted := make([]string, len(r.Metrics))
		copy(sorted, r.Metrics)
		slices.Sort(sorted)
		sorted = slices.Compact(sorted)

		var expr string
		if len(sorted) == 1 {
			expr = fmt.Sprintf("metric.name != %s", ottlString(sorted[0]))
		} else {
			expr = fmt.Sprintf("not IsMatch(metric.name, %s)", ottlAnchoredRegex(step.RawRegex))
		}
		base.kind = otelKindFilter
		base.ctx = otelCtxMetric
		base.readLabel = rules.MetricNameLabel
		base.exprs = []string{expr}
		return base, []string{rules.MetricNameLabel}, nil

	case rules.KindDropSeries:
		if r.Label == "" {
			base.kind = otelKindOmitted
			diag.addReason("unsupported", "multi_source_filter", "Use the Alloy export for a filter over joined source labels.")
			return base, nil, nil
		}
		base.kind = otelKindFilter
		base.readLabel = r.Label
		if r.Label == rules.MetricNameLabel {
			base.ctx = otelCtxMetric
		} else {
			base.ctx = otelCtxDatapoint
		}
		base.exprs = []string{ottlMatchCond(r.Label, step)}
		if isPrometheusResourceLabel(r.Label) {
			diag.addReason("warning", "prometheus_resource_label", otelResLabelGuidance)
		}
		return base, []string{r.Label}, nil

	case rules.KindKeepSeries:
		base.kind = otelKindFilter
		base.readLabel = r.Label
		if r.Label == rules.MetricNameLabel {
			base.ctx = otelCtxMetric
		} else {
			base.ctx = otelCtxDatapoint
		}
		base.exprs = []string{ottlNegatedMatchCond(r.Label, step)}
		if isPrometheusResourceLabel(r.Label) {
			diag.addReason("warning", "prometheus_resource_label", otelResLabelGuidance)
		}
		return base, []string{r.Label}, nil

	case rules.KindDropMetricLabel:
		lbl, ok := step.StaticTarget()
		if !ok {
			lbl = r.Label
		}
		base.kind = otelKindTransform
		base.ctx = otelCtxDatapoint
		base.exprs = []string{
			fmt.Sprintf("delete_key(datapoint.attributes, %s) where %s", ottlString(lbl), ottlMetricPredicate(r.Metric, r.MatchType)),
		}
		if isPrometheusResourceLabel(lbl) {
			diag.addReason("warning", "prometheus_resource_label", otelResLabelGuidance)
		}
		return base, []string{rules.MetricNameLabel}, []string{lbl}

	case rules.KindDropLabel:
		base.kind = otelKindTransform
		base.ctx = otelCtxDatapoint
		base.exprs = []string{
			fmt.Sprintf("delete_matching_keys(datapoint.attributes, %s)", ottlAnchoredRegex(step.RawRegex)),
		}
		if step.Regex != nil && (step.Regex.MatchString("job") || step.Regex.MatchString("instance")) {
			diag.addReason("warning", "prometheus_resource_label", otelResLabelGuidance)
		}
		return base, nil, nil

	case rules.KindKeepLabels:
		base.kind = otelKindTransform
		base.ctx = otelCtxDatapoint
		base.exprs = []string{
			fmt.Sprintf("keep_matching_keys(datapoint.attributes, %s)", ottlAnchoredRegex(step.RawRegex)),
		}
		if step.Regex != nil && (!step.Regex.MatchString("job") || !step.Regex.MatchString("instance")) {
			diag.addReason("warning", "prometheus_resource_label", otelResLabelGuidance)
		}
		return base, nil, nil

	case rules.KindReplace:
		return translateOTelReplace(step, diag, base)

	default:
		base.kind = otelKindOmitted
		diag.addReason("unsupported", "unsupported_rule_kind", "This rule kind has no OpenTelemetry Collector OTTL translation.")
		return base, nil, nil
	}
}

func translateOTelReplace(step rules.CompiledStep, diag *ruleDiag, base otelItem) (otelItem, []string, []string) {
	// Sub-case A: dynamic target_label.
	dst, ok := step.StaticTarget()
	if !ok {
		base.kind = otelKindOmitted
		diag.addReason("unsupported", "dynamic_target_label", "OTTL cannot expand regex captures into dynamic attribute keys.")
		return base, nil, nil
	}

	// Sub-case B: target_label == "__name__" from non-["__name__"] source_labels.
	if dst == rules.MetricNameLabel && (len(step.SourceLabels) != 1 || step.SourceLabels[0] != rules.MetricNameLabel) {
		base.kind = otelKindOmitted
		diag.addReason("unsupported", "datapoint_to_metric_name_replace", "metric.name is shared across all datapoints of an OTel Metric and cannot be renamed safely per datapoint.")
		return base, nil, nil
	}

	// Sub-case C: multi-source replace.
	if len(step.SourceLabels) > 1 {
		base.kind = otelKindOmitted
		diag.addReason("unsupported", "multi_source_replace", `OTTL Concat formats missing attributes as "<nil>" instead of ""; multi-source replace rules are omitted to avoid silent semantic drift.`)
		return base, nil, nil
	}

	src := step.SourceLabels[0]
	base.kind = otelKindTransform

	repl, isStaticRepl := step.StaticReplacement()
	switch {
	// Sub-case D: static empty replacement -> delete_key.
	case isStaticRepl && repl == "":
		base.ctx = otelCtxDatapoint
		base.exprs = []string{
			fmt.Sprintf("delete_key(datapoint.attributes, %s) where %s", ottlString(dst), ottlMatchCond(src, step)),
		}

	// Sub-case E: static non-empty replacement -> set.
	case isStaticRepl:
		if src == rules.MetricNameLabel && dst == rules.MetricNameLabel {
			base.ctx = otelCtxMetric
		} else {
			base.ctx = otelCtxDatapoint
		}
		base.exprs = []string{
			fmt.Sprintf("set(%s, %s) where %s", ottlAttrPath(dst), ottlString(repl), ottlMatchCond(src, step)),
		}

	// Sub-case F: capture replacement.
	default:
		pat := ottlAnchoredRegex(step.RawRegex)
		replLit := ottlString(step.Replacement)
		switch {
		case src == rules.MetricNameLabel && dst == rules.MetricNameLabel:
			base.ctx = otelCtxMetric
			base.exprs = []string{
				fmt.Sprintf("replace_pattern(metric.name, %s, %s)", pat, replLit),
			}
			diag.addReason("warning", "replace_empty_value_semantics", "Empty replacement expansion cannot delete a metric in OTTL; verify the replacement never evaluates to empty.")

		case src == rules.MetricNameLabel:
			base.ctx = otelCtxDatapoint
			dstPath := ottlAttrPath(dst)
			matchExpr := fmt.Sprintf("IsMatch(metric.name, %s)", pat)
			base.exprs = []string{
				fmt.Sprintf("set(%s, metric.name) where %s", dstPath, matchExpr),
				fmt.Sprintf("replace_pattern(%s, %s, %s) where %s", dstPath, pat, replLit, matchExpr),
				fmt.Sprintf("delete_key(datapoint.attributes, %s) where %s and %s == \"\"", ottlString(dst), matchExpr, dstPath),
			}

		case src == dst:
			base.ctx = otelCtxDatapoint
			dstPath := ottlAttrPath(dst)
			base.exprs = []string{
				fmt.Sprintf("replace_pattern(%s, %s, %s)", dstPath, pat, replLit),
				fmt.Sprintf("delete_key(datapoint.attributes, %s) where %s == \"\"", ottlString(dst), dstPath),
			}
			if step.Regex != nil && step.Regex.MatchString("") {
				diag.addReason("warning", "missing_attribute_replace", "OTTL replace_pattern is a no-op on missing attributes and will not synthesise a value when the source attribute is absent.")
			}

		default:
			base.ctx = otelCtxDatapoint
			srcPath := ottlAttrPath(src)
			dstPath := ottlAttrPath(dst)
			matchExpr := fmt.Sprintf("IsMatch(%s, %s)", srcPath, pat)
			base.exprs = []string{
				fmt.Sprintf("set(%s, %s) where %s", dstPath, srcPath, matchExpr),
				fmt.Sprintf("replace_pattern(%s, %s, %s) where %s", dstPath, pat, replLit, matchExpr),
				fmt.Sprintf("delete_key(datapoint.attributes, %s) where %s and %s == \"\"", ottlString(dst), matchExpr, dstPath),
			}
			if step.Regex != nil && step.Regex.MatchString("") {
				diag.addReason("warning", "missing_attribute_replace", "OTTL replace_pattern and IsMatch are no-ops on missing attributes and will not synthesise a value when the source attribute is absent.")
			}
		}
	}

	if isPrometheusResourceLabel(src) || isPrometheusResourceLabel(dst) {
		diag.addReason("warning", "prometheus_resource_label", otelResLabelGuidance)
	}
	return base, []string{src}, []string{dst}
}

func omittedAffectsAny(om rules.CompiledStep, readLabels, targetLabels []string) bool {
	for _, lbl := range readLabels {
		if om.MutatesLabel(lbl) {
			return true
		}
	}
	for _, lbl := range targetLabels {
		if om.MutatesLabel(lbl) {
			return true
		}
	}
	return false
}

// hoistOTelFilters hoists filter items ahead of immediately preceding transform
// and omitted items whenever none of them mutate the filter's read label,
// collapsing independent mixed runs without altering evaluation semantics.
func hoistOTelFilters(items []otelItem) []otelItem {
	ordered := make([]otelItem, 0, len(items))
	for _, cur := range items {
		if cur.kind != otelKindFilter {
			ordered = append(ordered, cur)
			continue
		}

		insertIdx := len(ordered)
		blocked := false
		for j := len(ordered) - 1; j >= 0; j-- {
			prev := ordered[j]
			if prev.kind == otelKindFilter {
				insertIdx = j + 1
				break
			}
			if prev.step.MutatesLabel(cur.readLabel) {
				blocked = true
				break
			}
			insertIdx = j
		}
		if blocked || insertIdx == len(ordered) {
			ordered = append(ordered, cur)
			continue
		}
		ordered = slices.Insert(ordered, insertIdx, cur)
	}
	return ordered
}

func groupOTelStages(items []otelItem) []otelStage {
	var stages []otelStage
	for _, it := range items {
		if it.kind == otelKindOmitted {
			continue
		}
		if len(stages) == 0 || stages[len(stages)-1].kind != it.kind {
			stages = append(stages, otelStage{kind: it.kind, items: []otelItem{it}})
			continue
		}
		stages[len(stages)-1].items = append(stages[len(stages)-1].items, it)
	}
	return stages
}

func writeOTelHeader(b *strings.Builder, procNames []string) {
	b.WriteString("# Add to service.pipelines.metrics.processors in this order: [")
	b.WriteString(strings.Join(procNames, ", "))
	b.WriteString("]\n")
	b.WriteString("# Note: metric.name matches Prometheus names verbatim; adjust if prometheusreceiver normalises names.\n")
}

func writeOTelStage(b *strings.Builder, procKey string, st otelStage) {
	b.WriteString("  ")
	b.WriteString(procKey)
	b.WriteString(":\n")
	b.WriteString("    error_mode: ignore\n")

	if st.kind == otelKindFilter {
		b.WriteString("    metric_conditions:\n")
		var metricItems, dpItems []otelItem
		for _, it := range st.items {
			if it.ctx == otelCtxMetric {
				metricItems = append(metricItems, it)
			} else {
				dpItems = append(dpItems, it)
			}
		}
		if len(metricItems) > 0 {
			b.WriteString("      - conditions:\n")
			writeOTelItems(b, metricItems)
		}
		if len(dpItems) > 0 {
			b.WriteString("      - conditions:\n")
			writeOTelItems(b, dpItems)
		}
		return
	}

	b.WriteString("    metric_statements:\n")
	var curCtx otelContext
	for _, it := range st.items {
		if it.ctx != curCtx {
			b.WriteString("      - statements:\n")
			curCtx = it.ctx
		}
		writeOTelItems(b, []otelItem{it})
	}
}

func writeOTelItems(b *strings.Builder, items []otelItem) {
	for _, it := range items {
		if it.comment != "" {
			b.WriteString("          # ")
			b.WriteString(it.comment)
			b.WriteByte('\n')
		}
		if it.warningComment != "" {
			b.WriteString("          # ")
			b.WriteString(it.warningComment)
			b.WriteByte('\n')
		}
		for _, expr := range it.exprs {
			b.WriteString("          - ")
			b.WriteString(yamlSingleQuote(escapeConfmap(expr)))
			b.WriteByte('\n')
		}
	}
}

func isPrometheusResourceLabel(name string) bool {
	return name == "job" || name == "instance"
}

func ottlString(s string) string {
	return strconv.Quote(s)
}

func ottlAnchoredRegex(raw string) string {
	return ottlString("^(?s:" + raw + ")$")
}

func ottlAttrPath(label string) string {
	if label == rules.MetricNameLabel {
		return "metric.name"
	}
	return fmt.Sprintf("datapoint.attributes[%s]", ottlString(label))
}

func ottlMetricPredicate(metric, matchType string) string {
	switch matchType {
	case rules.MatchExact:
		return fmt.Sprintf("metric.name == %s", ottlString(metric))
	case rules.MatchPrefix:
		return fmt.Sprintf("IsMatch(metric.name, %s)", ottlAnchoredRegex(regexp.QuoteMeta(metric)+".*"))
	case rules.MatchSuffix:
		return fmt.Sprintf("IsMatch(metric.name, %s)", ottlAnchoredRegex(".*"+regexp.QuoteMeta(metric)))
	case rules.MatchRegex:
		return fmt.Sprintf("IsMatch(metric.name, %s)", ottlAnchoredRegex(metric))
	default:
		return fmt.Sprintf("metric.name == %s", ottlString(metric))
	}
}

func ottlMatchCond(src string, step rules.CompiledStep) string {
	pat := ottlAnchoredRegex(step.RawRegex)
	if src == rules.MetricNameLabel {
		return fmt.Sprintf("IsMatch(metric.name, %s)", pat)
	}
	attr := ottlAttrPath(src)
	if step.Regex != nil && step.Regex.MatchString("") {
		return fmt.Sprintf("%s == nil or IsMatch(%s, %s)", attr, attr, pat)
	}
	return fmt.Sprintf("IsMatch(%s, %s)", attr, pat)
}

func ottlNegatedMatchCond(label string, step rules.CompiledStep) string {
	pat := ottlAnchoredRegex(step.RawRegex)
	if label == rules.MetricNameLabel {
		return fmt.Sprintf("not IsMatch(metric.name, %s)", pat)
	}
	attr := ottlAttrPath(label)
	if step.Regex != nil && step.Regex.MatchString("") {
		return fmt.Sprintf("%s != nil and not IsMatch(%s, %s)", attr, attr, pat)
	}
	return fmt.Sprintf("%s == nil or not IsMatch(%s, %s)", attr, attr, pat)
}

func escapeConfmap(expr string) string {
	return strings.ReplaceAll(expr, "$", "$$")
}

func yamlSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
