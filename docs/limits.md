---
title: Limits
description: The size caps on cardiscope requests, catalogue, rules, queries and scrapes, and where its predictions are estimates.
kind: reference
reader: operator
---

# Limits

This page lists the caps built into `cardiscope` and the places where its figures are estimates.
The caps you can change are flags, listed in [Configuration](configuration.md#capacity-and-history).
The others are fixed.

## Catalogue

| Limit | Value |
| --- | --- |
| Active series | `-max-series`, `1000000` by default, which is also the most |
| Series of one metric | `-max-series-per-metric-percent` of `-max-series`, `50` by default |
| Label pairs | 16 times `-max-series` |
| Metrics | 25,000 |
| Label names | 25,000 |
| Stored strings | 128 MiB |
| Metric help and unit | Cut to 1,024 and 128 bytes |

What happens at a series cap is described in [The per-metric cap](configuration.md#the-per-metric-cap).

## One Remote-Write request

| Limit | Value |
| --- | --- |
| Compressed body | 8 MiB |
| Decompressed body | 32 MiB |
| Estimated decoded batch heap | 32 MiB |
| Series | 20,000 |
| Label pairs | 320,000 |
| Labels on one series | 128 |
| Label name and value | 1 KiB and 4 KiB |
| Samples | 100,000 |
| Native histograms | 20,000 |
| Exemplars | 20,000 |

An estimated decoded batch heap over 32 MiB returns `413` with `decoded batch too large`. Split the
batch into smaller requests. Other request-wide limits also cause the request to be refused. Series
over a per-series limit are skipped; valid series in the request can still be recorded. At most 64
writes are handled at once.

## Rules

| Limit | Value |
| --- | --- |
| Rules in a set | 200 |
| Regular expression length | 1,024 |
| Metric names in one `keep_metrics` rule | 500 |

## Queries

| Limit | Value |
| --- | --- |
| Queries running at once | 4 |
| Time per query | 15 seconds |
| Samples per query | 1,000,000 |
| Steps in a range query | 1,200 |
| Native histogram results | 10 series and 120 steps |
| Series merged into one by the rules in `query` or `query_range` (`rule_mode=after`) | 1,000 |
| Query request size | 64 KiB by `POST`, 16 KiB by `GET` |

## Active scraping

| Limit | Value |
| --- | --- |
| Interval targets | 64 |
| Interval | 5 seconds to 1 hour |
| Response size | 8 MiB compressed and 8 MiB decompressed |
| Time per scrape | 10 seconds |

## Where the figures are estimates

- **Samples per minute** are tracked per metric, not per series. For a `drop_series` or
  `keep_series` rule, the dropped share is worked out in proportion to the dropped series. If series
  of one metric are scraped at different intervals, the figure is approximate.
- **One pasted snapshot** cannot show a sample rate, so samples per minute are blank.
- **Series over a cap** are not stored, so predictions and history leave them out.
- **The After view** does not sum series that a rule collapses. One sample wins per timestamp, as
  with Alloy relabelling. Adaptive Metrics aggregates instead.

## History

History holds `-history-retention` of samples within a disk budget, and drops the oldest first when
the budget is full. Samples older than 30 minutes (or than your retention, if shorter) or more than
10 minutes in the future are left out of history, but their series still appear in the catalogue.
See [Sample history on disk](configuration.md#sample-history-on-disk).

For memory sizing, see [Sizing memory](configuration.md#sizing-memory).
