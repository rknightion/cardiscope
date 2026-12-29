---
title: Rules and exports
description: Write keep, drop and relabel rules, preview their effect on series and cost, then export configuration for your pipeline.
kind: guide
reader: user
---

# Rules and exports

A workspace holds one ordered rule set. Workbench previews and saved-rule exports use that set.
API clients can also preview and export unsaved candidates.

<video controls preload="metadata" poster="assets/screenshots/rules.png" style="width: 100%; border-radius: 6px;">
  <source src="assets/videos/docs-rules-exports.mp4" type="video/mp4">
  Your browser does not support embedded video. <a href="assets/videos/docs-rules-exports.mp4">Download the Rules and exports walkthrough (MP4)</a>.
</video>

## Rules

Rules apply from top to bottom. Each row shows what it does and how many series it drops, collapses or
mutates. See [Relabel traces](api.md#relabel-traces) for how mutations are counted. Use the arrows to reorder,
the checkbox to turn a rule off without deleting it, and **Edit** or **Delete** to change it.
**Undo delete** restores the last deleted rule in its original position until another rule edit or
workspace reset. **Clear all** asks for confirmation and cannot be undone. **Import JSON** and
**Export JSON** move a rule set in and out of the workspace.

![The Rules view, with five rules and the series before and after.](assets/screenshots/rules.png)

The kinds of rule are:

| Kind | Does |
| --- | --- |
| `drop_metric` | Drops metrics matched by exact name, prefix, suffix or regex |
| `keep_metrics` | Keeps only the listed metric names and drops every other metric |
| `drop_metric_label` | Drops one label from metrics matched by exact name, prefix or suffix, collapsing series that become identical |
| `drop_label` | Drops a label from every metric |
| `keep_labels` | Keeps only the listed labels |
| `drop_series` | Drops series whose label value or joined source-label values match a regex |
| `keep_series` | Keeps only series whose label value or joined source-label values match a regex |
| `replace` | A relabel `replace` with source labels, separator, regex, target label and replacement |

You rarely need to write these by hand. The Overview, Metric Detail and Labels views create them from a
click. **Add rule** is for the rest. **Dry run** validates a rule and shows its predicted effect without
saving it, and the view shows a warning when a rule collapses many series into few, so you can check the
merge is what you meant.

For a `drop_series` or `keep_series` rule with joined sources, omit `label` and provide 1 to 16 `source_labels`
and a `regex`. The values are joined with `separator`, which defaults to `;`. Missing labels
contribute an empty value. The regex matches the whole joined string, including newlines. Alloy and
Prometheus relabel YAML export the joined filter. The OpenTelemetry Collector and Adaptive Metrics
exporters mark it `unsupported` and omit it, so series the filter would drop can pass through. If no
rules translate to OpenTelemetry Collector processors, the export contains a no-op filter. Use the
Alloy or Prometheus relabel YAML export to apply the joined filter. See [Literal value filters](api.md#literal-value-filters)
to build a filter for selected metrics and values.

In the rule editor, enter source labels as comma-separated names or a JSON array. Source labels
take precedence over **Label** for series rules. Leave **Separator** blank for the default, or
enter `""` for no separator. A JSON string can represent a separator containing a newline.

API callers updating rules with `PUT /api/v1/rules` must send the matching `If-Match` revision `ETag`
from `GET /api/v1/rules` (`428` when omitted, `412` when stale or `*`). If another browser tab changes
the rules while you edit, the workbench reloads the latest set instead of silently overwriting it.

### Reading the preview

- **Dropped** series are gone after the rules.
- **Collapsed** series are merged because a dropped label made them identical.
- **Billable series** divide estimated samples per minute by the sidebar's **Included DPM / series**
  (`1` by default). For example, scraping every 15 seconds sends 4 data points per minute (4 DPM), so
  each active series bills as 4x on a 1 DPM plan.

Samples per minute are estimated from what arrived recently, so the billable figures are estimates.
Series counts are the series `cardiscope` holds.

!!! note "Dropping a label with relabelling vs Adaptive Metrics"
    Alloy `prometheus.relabel` drops labels without summing values: when multiple series collapse into
    one, one sample wins per timestamp. Prometheus relabelling also drops labels without summing values.
    That is safe for redundant labels or when you drop the metric, but can distort counters if you drop
    a label that splits traffic. Grafana Cloud Adaptive Metrics aggregates across the dropped label
    using the aggregation you choose on the **Output** view.

### Previewing a two-stage rollout

A [two-stage draft](api.md#unsaved-candidates) estimates what crosses the wire separately from
what the backend retains. If a counter has two regions and two replicas per region, a collector
filter keeping one region sends two of the four observed series. A backend rule that aggregates
away replica with one function retains one series. The collector still sends both surviving
series and their samples; removing a label in Alloy is not aggregation.

Sent DPM assumes the surviving series have the same average input rate as the other series of
their metric. Backend DPM assumes one point per minute per aggregation output; each selected
function creates its own output. A short capture can give series counts without enough data for
a DPM estimate. A capped capture, collector identity collision, unsafe type or label combination,
or partial translation can leave the combined estimate unavailable. The response still reports
coverage and identifies the problem rather than counting an unsupported change as savings.

The backend rules are structured JSON. Use them when you already manage a Terraform ruleset; do
not mix individual rule resources and a ruleset for the same segment.

## Exports

The **Output** view and the `/api/v1/emit/*` endpoints (add `?download=true` for a file) emit six
formats from the same rule set. An API client comparing alternatives can also
[preview and export unsaved candidates](api.md#unsaved-candidates) without replacing the saved rules.
Prometheus relabel YAML is available for saved rules only.

![The Output view showing the generated Alloy prometheus.relabel blocks.](assets/screenshots/export-alloy.png)

| Format | Endpoint | What you get |
| --- | --- | --- |
| Alloy `prometheus.relabel` | `GET /api/v1/emit/alloy` | Copy-ready River blocks, checked against `alloy fmt` and `alloy validate`, with optional Fleet Management pipeline headers |
| Prometheus relabel YAML | `GET /api/v1/emit/relabel-yaml` | A list of relabel configurations for the saved rules |
| OpenTelemetry Collector | `GET /api/v1/emit/otel` | `filter` and `transform` processor YAML (`error_mode: ignore`) using OTTL `metric_conditions` and `metric_statements`, with a per-rule expressibility note and an optional `processor_name` |
| Adaptive Metrics JSON | `GET /api/v1/emit/adaptive-metrics` | Grafana Cloud Adaptive Metrics rules, with per-rule expressibility and aggregation choice |
| Terraform HCL | `GET /api/v1/emit/terraform` | `terraform fmt` canonical `grafana-adaptive-metrics_rule` resources for the `grafana/grafana-adaptive-metrics` provider, with optional `segment` and `include_provider=true` |
| Markdown summary | `GET /api/v1/emit/summary` | A change summary with the projections, top metrics, active rules, Alloy config and Adaptive Metrics JSON, for a review or a pull request |

### Expressibility

Not every rule can be written in every format. The Adaptive Metrics and OpenTelemetry tabs list each rule
with a status, so you can see what was emitted exactly, what carries a warning, and what has no
equivalent. A rule such as a regex `drop_series` has no Adaptive Metrics form and is marked
`unsupported`, rather than being emitted wrongly.

![The Adaptive Metrics JSON tab, with a status for each rule and the generated JSON.](assets/screenshots/export-adaptive.png)

For Adaptive Metrics, a rule that needs an aggregation choice shows a banner. Pick the aggregation in the
table and press **Apply**.

The Prometheus YAML export omits disabled rules and steps that Prometheus rejects or the exporter
cannot represent. Omitted steps have warning comments in the YAML, so review and resolve them before
applying the configuration or those steps will not take effect. If no steps remain, the export contains
an empty list.

### Applying exported rules

For Prometheus, open **Prometheus relabel YAML** in **Output** and download `relabel-configs.yaml`
or copy the displayed list. Paste it under `metric_relabel_configs` or `write_relabel_configs` in
your Prometheus configuration. The API returns the YAML in a JSON `content` field, or as a raw YAML
file with `?download=true`.

In Grafana Alloy, insert the exported `prometheus.relabel` block between `prometheus.scrape` and
`prometheus.remote_write` so metrics are filtered before they leave the agent:

```alloy
prometheus.scrape "app" {
	targets    = [{ __address__ = "app.example.com:9090", job = "app" }]
	forward_to = [prometheus.relabel.cardiscope_drop.receiver]
}

// Paste the exported prometheus.relabel block here, forwarding to your remote_write receiver.
prometheus.relabel "cardiscope_drop" {
	forward_to = [prometheus.remote_write.metrics_prod.receiver]
	// ... exported rule blocks ...
}
```

[`examples/fleet-management-pipeline.alloy`](https://github.com/rknightion/cardiscope/blob/main/examples/fleet-management-pipeline.alloy)
shows a complete pipeline wired end to end.

## Enforcing rules and forwarding

`cardiscope` is a preview tool by default. It shows the effect of rules and never changes what a sender
sees. If you configure `-forward-url` at startup, it can also pass traffic on to a downstream
Remote-Write endpoint:

- The workspace starts in preview-only mode (`enforce_forwarding: false`), so exploratory traffic never
  leaks unfiltered metrics downstream.
- Any authenticated caller, or a local loopback user, can opt in to live enforcement with the sidebar
  toggle or `PATCH /api/v1/workspace` and `{"enforce_forwarding": true}`. A workspace reset turns it off
  again.
- With enforcement on, the series that survive the rules are forwarded synchronously before the upstream
  write is acknowledged. The workbench keeps showing the metrics as they arrived, before rules.
- Pasted and scraped snapshots stay preview only and are never forwarded.

The downstream URL, TLS and credential settings are in [Configuration](configuration.md#forwarding).
Because one token carries every power, see the notes in [Security](security.md#outbound-features) before
you enable it on a shared instance.
