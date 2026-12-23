---
title: Offline snapshots
description: Save a workspace's captured series to a file, load it into any cardiscope later, and review rules against the same cardinality without the live exporter.
kind: guide
reader: user
---

# Offline catalogue snapshots

A snapshot puts the workspace's captured series in a file you keep. Someone who cannot reach the live
instance or the exporter can then load it and review rules against the same cardinality later.

<video controls preload="metadata" poster="assets/screenshots/overview.png" style="width: 100%; border-radius: 6px;">
  <source src="assets/videos/docs-quickstart-snapshots.mp4" type="video/mp4">
  Your browser does not support embedded video. <a href="assets/videos/docs-quickstart-snapshots.mp4">Download the Quickstart and snapshots walkthrough (MP4)</a>.
</video>

Download one with **Download snapshot** in the Overview header, and load it into any `cardiscope` with
**Import snapshot**. Or use the API:

```bash
curl -fsS -o cardiscope-snapshot.v1.ndjson.gz http://127.0.0.1:8080/api/v1/workspace/snapshot

curl -fsS -X POST 'http://127.0.0.1:8080/api/v1/workspace/import?rules=replace' \
  -H 'Content-Type: application/gzip' \
  -H 'X-Cardiscope-CSRF: 1' \
  --data-binary @cardiscope-snapshot.v1.ndjson.gz
```

With authentication enabled, send the shared token as for any other API call. `rules=replace` installs
the snapshot's rules and `rules=keep` keeps the workspace's own. An optional `included_dpm` overrides
the snapshot's value.

## What import does

**Import replaces the workspace's data.** It resets the workspace first, so the captured series and
sample history are gone even when the file is rejected part way through. A file that is not a snapshot,
is a newer format, or holds more series than `-max-series` is refused before the reset. Import is
refused while interval scrape targets exist.

Afterwards the workspace is **read-only until you reset it**:

- Remote-Write gets `409`, so senders drop those batches.
- Paste, scrapes and forwarding are refused.
- Rules, dry runs, predictions and every export work exactly as on a live workspace.
- Samples per minute are frozen at capture, there is no sample history for charts or Explore, and
  nothing is written to disk.

Predictions on the import match the source's totals exactly. Per-metric results can differ when rules
rename or merge metrics, because which source metric keeps a merged series depends on visit order.

## What the file holds

The file holds, raw and unredacted:

- every captured series' full label set;
- each metric's type, help, unit and estimated samples per minute;
- the workspace's cap and overflow state;
- the rule set;
- the exporting `cardiscope` version and times.

It never holds the auth token, login cookies, this instance's address or host name, the forwarding URL
or credentials, scrape target URLs, other settings, sample values or timestamps, histogram buckets,
exemplars, or sample history.

Host names that a sender put into label values (an `instance` label, say) are captured data and are in
the file. Anyone with the file can read everything in it, and `cardiscope` keeps no copy. Share it only
with people who may see the data it came from, and delete it when the review is done.

The file is gzip-compressed JSON lines, so `gunzip -c` reads it. By default both export and import cap the
decompressed stream at `2 GiB` (`-snapshot-max-bytes` or `CARDISCOPE_SNAPSHOT_MAX_BYTES`, valid range
`1 MiB` to `16 GiB`), so an instance can always reload its own export; the compressed upload body cap
stays fixed at `256 MiB`. The format, limits and validation are in
[Section 15 of the design](design.md#15-offline-catalogue-snapshots-18-internalsnapshot).
