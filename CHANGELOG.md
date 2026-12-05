# Changelog

## 1.0.0 (2026-12-05)


### Features

* add overview history banner, container data dir, and combined 100k load gates ([#66](https://github.com/rknightion/cardiscope/issues/66)) ([42deb72](https://github.com/rknightion/cardiscope/commit/42deb72b09127390eac68ca91269c26c8a864c43))
* **api:** add metrics rule-outcome filter and affecting-rules attribution ([#73](https://github.com/rknightion/cardiscope/issues/73)) ([24e0cb3](https://github.com/rknightion/cardiscope/commit/24e0cb3ad132c78d8b68b8339d50ad0d9b23070e))
* **catalogue:** add RecordWithAdmissions and HasSeries seams ([#54](https://github.com/rknightion/cardiscope/issues/54)) ([986addb](https://github.com/rknightion/cardiscope/commit/986addbe1d54bf3388c859d569a9e6dd921141dc))
* **config:** add M9/M10 history and query config seam and observer interfaces ([#51](https://github.com/rknightion/cardiscope/issues/51)) ([7a9e5cf](https://github.com/rknightion/cardiscope/commit/7a9e5cf5b12ad0cded2604eee20ab75cf83a4acc))
* **history:** add .csg v1 segment writer, reader, zstd pool, and FD-bounded SegmentReader ([#59](https://github.com/rknightion/cardiscope/issues/59)) ([e6df97b](https://github.com/rknightion/cardiscope/commit/e6df97b2f6ede3bce9f1b16590b5fd9da0841088))
* **history:** add L0-to-L1 epoch coalescing, retention, eviction, and disk degradation ([#61](https://github.com/rknightion/cardiscope/issues/61)) ([70e6ba7](https://github.com/rknightion/cardiscope/commit/70e6ba7c33edeb17a61960d24833ef007e6daf02))
* **history:** add s2-framed ActiveSpool and range-partitioned streaming seal ([#60](https://github.com/rknightion/cardiscope/issues/60)) ([f97a61e](https://github.com/rknightion/cardiscope/commit/f97a61ea64181f5389da8b790ad87d40d56dacee))
* **history:** add scratch directory lifecycle, OS lockfile/statfs, safe wipe, and atomic disk budget ([#55](https://github.com/rknightion/cardiscope/issues/55)) ([374d831](https://github.com/rknightion/cardiscope/commit/374d831ec282010963eb41e2862b9fe952881573))
* **history:** add SessionStore, ReadSnapshot, and Manager worker pool ([#63](https://github.com/rknightion/cardiscope/issues/63)) ([012c75a](https://github.com/rknightion/cardiscope/commit/012c75a445c91d60508c1bd3085a4bbc6c2424fe))
* implement M1 config, pipeline seam, host guard, and PRW 2.0/1.0 receiver ([#27](https://github.com/rknightion/cardiscope/issues/27)) ([7ef87e7](https://github.com/rknightion/cardiscope/commit/7ef87e71263b955dc131f2c546c015728426ff5a))
* implement M2 bounded sharded cardinality engine and HLL overflow ([#31](https://github.com/rknightion/cardiscope/issues/31)) ([db71549](https://github.com/rknightion/cardiscope/commit/db71549e770059b8a0a40b8856be14f8058e5c57))
* implement M3 rule IR, relabel engine, predictor, Alloy emitter, and relabeldiff ([#32](https://github.com/rknightion/cardiscope/issues/32)) ([a1d4768](https://github.com/rknightion/cardiscope/commit/a1d4768a24f387f238b119842102f58133892b96))
* implement M5 default session store, CSRF, JSON API v1, and embedded Web UI ([#35](https://github.com/rknightion/cardiscope/issues/35)) ([219061d](https://github.com/rknightion/cardiscope/commit/219061daf8d4bc0f7261ac45069f27bd7b6b6f42))
* implement M6 Adaptive Metrics emitter, Markdown summary, and exposition text ingest ([#37](https://github.com/rknightion/cardiscope/issues/37)) ([e6aa8dd](https://github.com/rknightion/cardiscope/commit/e6aa8ddea06fc0e58626c86008c7daa80c92d359))
* implement M7 multi-session auth, cookie login, rate limits, and /metrics ([#38](https://github.com/rknightion/cardiscope/issues/38)) ([331c67e](https://github.com/rknightion/cardiscope/commit/331c67e3f724973fafe580af4f277a8f5a487227))
* **ingest:** decode and validate native histograms, exemplars, and sample payloads ([#58](https://github.com/rknightion/cardiscope/issues/58)) ([0cee2f2](https://github.com/rknightion/cardiscope/commit/0cee2f2dd80071b491e6968d0f160cb9d8273ef3))
* **query:** add PromQL query engine, rule overlay, and differential tests ([#67](https://github.com/rknightion/cardiscope/issues/67)) ([6ead568](https://github.com/rknightion/cardiscope/commit/6ead56804198fd86926f784a16ce3e271f5a48a4))
* **rules:** export provenance helpers, EvalWorkspace, and fix stepMayMutateName ([#53](https://github.com/rknightion/cardiscope/issues/53)) ([771db47](https://github.com/rknightion/cardiscope/commit/771db471857bb0c73b57abae4e3d46df77a1fdae))
* **web:** implement M12 desktop workbench redesign and uPlot charting ([#74](https://github.com/rknightion/cardiscope/issues/74)) ([acadb99](https://github.com/rknightion/cardiscope/commit/acadb99b98e0dade0fa704bce652b4bdcc5ba6a8))
* **web:** vendor uPlot, self-hosted fonts, CSP font-src, and licences ([#72](https://github.com/rknightion/cardiscope/issues/72)) ([2be45ed](https://github.com/rknightion/cardiscope/commit/2be45ed06129b0d50cc6374059e5a120ca252ace))
* wire PromQL query API, /prom/ origin guard, query selfobs, and 1h history default ([#68](https://github.com/rknightion/cardiscope/issues/68)) ([2fa2014](https://github.com/rknightion/cardiscope/commit/2fa2014ae9e4b38342ca26af57df6a0e787c06b7))
* wire rolling sample history into config, session, api, selfobs, and main ([#64](https://github.com/rknightion/cardiscope/issues/64)) ([e3bb15d](https://github.com/rknightion/cardiscope/commit/e3bb15d1863e9d620b6b0fb305103a57264758a3))


### Bug Fixes

* **catalogue:** update metric DPM and histogram flag before releasing shard lock ([#43](https://github.com/rknightion/cardiscope/issues/43)) ([392ebd0](https://github.com/rknightion/cardiscope/commit/392ebd0235c8b14a5a8b9b95265f4a524a6cdf5d))
* **deps:** update module github.com/prometheus/common to v0.74.0 ([#70](https://github.com/rknightion/cardiscope/issues/70)) ([5a9f821](https://github.com/rknightion/cardiscope/commit/5a9f82101de2aea2fb33e525a66ae3d6099c05da))
* **history:** synchronise sealedSegment.deleted with atomic.Bool ([#65](https://github.com/rknightion/cardiscope/issues/65)) ([eda0fea](https://github.com/rknightion/cardiscope/commit/eda0feae35d66736e4768f9071b2de35836fcd02))
* report degraded session history and reject bare Origin delimiters ([#77](https://github.com/rknightion/cardiscope/issues/77)) ([87c41f5](https://github.com/rknightion/cardiscope/commit/87c41f50a243fe20ab19bb53a77f27cc1f28aa3c))
* **web:** size time-series charts to inner mount width ([#80](https://github.com/rknightion/cardiscope/issues/80)) ([296da29](https://github.com/rknightion/cardiscope/commit/296da2939b2c3e2c34deda2d56622264f1d7ccbf))


### Performance

* reduce VisitSeries locking and PredictCompiled allocations for 100k budget ([#36](https://github.com/rknightion/cardiscope/issues/36)) ([a218949](https://github.com/rknightion/cardiscope/commit/a218949c248c59e2774555ee41cab4b9db766f52))


### Refactoring

* **limit:** extract shared CountSemaphore and BytePool with TryAcquire and ReleasePartial ([#52](https://github.com/rknightion/cardiscope/issues/52)) ([d3e84c2](https://github.com/rknightion/cardiscope/commit/d3e84c204c9ef24b34e68acc297954c4bea6aaa4))
* remove runtime data redaction and secret scrubbing ([#34](https://github.com/rknightion/cardiscope/issues/34)) ([b6c1686](https://github.com/rknightion/cardiscope/commit/b6c1686856247883e51645dd68528dc52500bdec))
