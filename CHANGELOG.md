# Changelog

## [1.3.1](https://github.com/rknightion/cardiscope/compare/v1.3.0...v1.3.1) (2026-12-30)


### Bug Fixes

* preserve query history focus and recognise escaped dollar targets ([#496](https://github.com/rknightion/cardiscope/issues/496)) ([a18378f](https://github.com/rknightion/cardiscope/commit/a18378fce788dcd46e25f84e6dcff8d740bf66e9))

## [1.3.0](https://github.com/rknightion/cardiscope/compare/v1.2.1...v1.3.0) (2026-12-29)


### Features

* export saved rules as Prometheus relabel YAML ([#484](https://github.com/rknightion/cardiscope/issues/484)) ([987d2ca](https://github.com/rknightion/cardiscope/commit/987d2ca5b9dc5ec78a1c4eeef3ea2c72d04e7694))
* keep a clearable Explore query history in page memory ([#472](https://github.com/rknightion/cardiscope/issues/472)) ([d6e962f](https://github.com/rknightion/cardiscope/commit/d6e962fd9acd9869418f77f8890f26eb20c8ae7c))
* link label and metric details using opaque identifiers ([#475](https://github.com/rknightion/cardiscope/issues/475)) ([46caa1e](https://github.com/rknightion/cardiscope/commit/46caa1ec894b5f0d38d2042fd001e7fb278ebe5b))
* restore Explore controls and Output format from shared links ([#490](https://github.com/rknightion/cardiscope/issues/490)) ([359ab74](https://github.com/rknightion/cardiscope/commit/359ab74d0ed462f7f5ecb57867c5f9288f26bede))
* search rules by description or comment ([#487](https://github.com/rknightion/cardiscope/issues/487)) ([2ed0333](https://github.com/rknightion/cardiscope/commit/2ed033359409955cf78be6f83fd841163bdceba4))


### Bug Fixes

* cancel obsolete previews and preserve submitted query settings ([#483](https://github.com/rknightion/cardiscope/issues/483)) ([d305718](https://github.com/rknightion/cardiscope/commit/d305718b34a350aaae3ac755ba598ccc5e52a48d))
* distinguish metric-scoped and global series drops ([#467](https://github.com/rknightion/cardiscope/issues/467)) ([0a261bf](https://github.com/rknightion/cardiscope/commit/0a261bf3e9d5317883c0c6e1bd575549107ef8b3))
* keep applied aggregation choices editable through output refresh ([#476](https://github.com/rknightion/cardiscope/issues/476)) ([a38e16b](https://github.com/rknightion/cardiscope/commit/a38e16bb8fb29c8e6f4de44ea77b27acfd06e23c))
* keep keyboard focus through polling and table updates ([#480](https://github.com/rknightion/cardiscope/issues/480)) ([04d53c8](https://github.com/rknightion/cardiscope/commit/04d53c87dbfb9b2c580ce6ac330490886f0bc0ce))
* label workbench actions and announce validation and updates ([#485](https://github.com/rknightion/cardiscope/issues/485)) ([8d72217](https://github.com/rknightion/cardiscope/commit/8d72217ffbf59b128418bfbda2db8ef22e1755fd))
* rerun the current Explore query on range and step changes ([#486](https://github.com/rknightion/cardiscope/issues/486)) ([ba82fe1](https://github.com/rknightion/cardiscope/commit/ba82fe142fe3a6e3e2a8ad92a05c63c9f267e93b))
* return excess exemplar bytes to the query pool ([#481](https://github.com/rknightion/cardiscope/issues/481)) ([4783594](https://github.com/rknightion/cardiscope/commit/4783594f2a5017033bddbd166ed92c0211499080))


### Performance

* stream series previews for non-mutating rules ([#468](https://github.com/rknightion/cardiscope/issues/468)) ([0611d89](https://github.com/rknightion/cardiscope/commit/0611d8903ab2a4e790f1638b26785b7bed2e0876))


### Refactoring

* share histogram encoding and scratch file detachment ([#471](https://github.com/rknightion/cardiscope/issues/471)) ([ae8e4a0](https://github.com/rknightion/cardiscope/commit/ae8e4a09cfe762e2fb5366a06a061a938bfd04eb))
* share label discovery and remove unused internal exports ([#473](https://github.com/rknightion/cardiscope/issues/473)) ([9a52d81](https://github.com/rknightion/cardiscope/commit/9a52d812eba8341bd4f551e3fc81fcd0827f9555))
* share Prometheus request setup across seven handlers ([#474](https://github.com/rknightion/cardiscope/issues/474)) ([fedb574](https://github.com/rknightion/cardiscope/commit/fedb574b9ec8645ddf4a8591812b11a9f9a54c77))
* share the fixed-width histogram float decoder ([#478](https://github.com/rknightion/cardiscope/issues/478)) ([fb058d0](https://github.com/rknightion/cardiscope/commit/fb058d01d5cf83a7682ec14f818a45ab9ef5522a))

## [1.2.1](https://github.com/rknightion/cardiscope/compare/v1.2.0...v1.2.1) (2026-12-27)


### Bug Fixes

* **deps:** update module go.yaml.in/yaml/v3 to v4 ([#410](https://github.com/rknightion/cardiscope/issues/410)) ([3ed462f](https://github.com/rknightion/cardiscope/commit/3ed462f7db21d96fdec79c7c20319e0492eb82df))
* **emit:** include joined source_labels for drop_series rules in Markdown summary ([#413](https://github.com/rknightion/cardiscope/issues/413)) ([dd48216](https://github.com/rknightion/cardiscope/commit/dd4821694b9a1d73ec084cdd5e3da857d2935670))


### Performance

* **api:** deduplicate label-drop preview inline and report only admitted ingest counts ([#415](https://github.com/rknightion/cardiscope/issues/415)) ([b786779](https://github.com/rknightion/cardiscope/commit/b786779ec309d866aca658313cedaafe081d7ec7))

## [1.2.0](https://github.com/rknightion/cardiscope/compare/v1.1.1...v1.2.0) (2026-12-27)


### Features

* confirm rule deletion and explain per-series changes ([#366](https://github.com/rknightion/cardiscope/issues/366)) ([8251eb3](https://github.com/rknightion/cardiscope/commit/8251eb3d8d6bb1db688f9e4373446db176ba37cd))
* preview draft rules, search label values and compare projections ([#356](https://github.com/rknightion/cardiscope/issues/356)) ([de0b332](https://github.com/rknightion/cardiscope/commit/de0b332967f79e6d0d186c86bf2d874386ea71cb))
* suggest metric and label names in rule forms ([#370](https://github.com/rknightion/cardiscope/issues/370)) ([66934a3](https://github.com/rknightion/cardiscope/commit/66934a316265bbdb29420462b65c2d4814e6e13b))
* support keyboard chart inspection and zoom ([#369](https://github.com/rknightion/cardiscope/issues/369)) ([a5b68a3](https://github.com/rknightion/cardiscope/commit/a5b68a39032023bd082285acfc0512f23ec74ee1))


### Bug Fixes

* **api:** bound concurrent metric detail scans ([#406](https://github.com/rknightion/cardiscope/issues/406)) ([c55937a](https://github.com/rknightion/cardiscope/commit/c55937aa92bb2c25b12f5ceaf16b476f0a22ad79))
* **api:** match VisitMetricSeries callback signature in scoped values ([#403](https://github.com/rknightion/cardiscope/issues/403)) ([21da1f1](https://github.com/rknightion/cardiscope/commit/21da1f1e10a87976ab1d56291825d23a34bf60e3))
* **ci:** publish edge images from successful main CI ([#355](https://github.com/rknightion/cardiscope/issues/355)) ([c2b4b15](https://github.com/rknightion/cardiscope/commit/c2b4b1532b6985822217463f2dee3673189fa10a))
* **deps:** update module github.com/prometheus/common to v0.75.0 ([#348](https://github.com/rknightion/cardiscope/issues/348)) ([afb8471](https://github.com/rknightion/cardiscope/commit/afb8471ee053620b0c770d433e48c2f7af62052e))
* **emit:** omit filterprocessor join syntax when drop_series has no predicates ([#383](https://github.com/rknightion/cardiscope/issues/383)) ([e2ae7e9](https://github.com/rknightion/cardiscope/commit/e2ae7e97559c3fc1a798b2e33dd04ebf9649d222))
* **query:** reconcile a page of series in one history scan ([#357](https://github.com/rknightion/cardiscope/issues/357)) ([326ad52](https://github.com/rknightion/cardiscope/commit/326ad52e942cd695d6779e4e97306e66184ea862))
* require measured query coverage in the soak report ([#367](https://github.com/rknightion/cardiscope/issues/367)) ([6b4a51e](https://github.com/rknightion/cardiscope/commit/6b4a51e0813e0315ac292192ebba6ed303d87d1a))
* **web:** add skip-to-main link and restore keyboard focus navigation ([#400](https://github.com/rknightion/cardiscope/issues/400)) ([545aa53](https://github.com/rknightion/cardiscope/commit/545aa53bc7e2e55dda521857271da5159afc9412))
* **web:** clarify empty paste state and keyboard focus on Overview ([#398](https://github.com/rknightion/cardiscope/issues/398)) ([5a309a8](https://github.com/rknightion/cardiscope/commit/5a309a84396c4144709bf1db29e5c3dcf0ee3997))
* **web:** improve keyboard navigation, contrast and paste handling ([#358](https://github.com/rknightion/cardiscope/issues/358)) ([77e8a05](https://github.com/rknightion/cardiscope/commit/77e8a050e21213d1d5df31ec4ae2c419e0928260))
* **web:** preserve keyboard focus during refresh and in dialogs ([#354](https://github.com/rknightion/cardiscope/issues/354)) ([c9c953e](https://github.com/rknightion/cardiscope/commit/c9c953e538a0858b3a55ad66533f5a6ba0ccbfeb))
* **web:** serialize workbench polling, debounce searches, and restore rule focus ([#387](https://github.com/rknightion/cardiscope/issues/387)) ([bc5f5ce](https://github.com/rknightion/cardiscope/commit/bc5f5ce0cb1a08f054505bc38dab81f698ed2925))
* **web:** sync sticky selection bar height and reveal occluded focused controls ([#395](https://github.com/rknightion/cardiscope/issues/395)) ([8d62250](https://github.com/rknightion/cardiscope/commit/8d622502376f3dd5f2cd0a11fb030c07a577321c))


### Performance

* **api:** filter unselected metrics before decoding labels in scoped value search ([#389](https://github.com/rknightion/cardiscope/issues/389)) ([64ea7d5](https://github.com/rknightion/cardiscope/commit/64ea7d589992f900ef45b1240b98abab78563115))
* **ingest:** pre-size PRW 2.0 label slices from packed labels_refs varint count ([#385](https://github.com/rknightion/cardiscope/issues/385)) ([b431265](https://github.com/rknightion/cardiscope/commit/b431265e20e1880a5e27e026a239059141a913b8))
* **rules:** memoize regex evaluation in EvalWorkspace and EvalSeries preview paths ([#391](https://github.com/rknightion/cardiscope/issues/391)) ([f1b3755](https://github.com/rknightion/cardiscope/commit/f1b375561736be54ef40b59282384ddc9c978f79))
* speed up label reads and preview series savings ([#368](https://github.com/rknightion/cardiscope/issues/368)) ([f18bfd4](https://github.com/rknightion/cardiscope/commit/f18bfd42f837e2ca189063734ac88a52fb71267d))


### Refactoring

* share histogram decoding and segment output handling ([#375](https://github.com/rknightion/cardiscope/issues/375)) ([974c514](https://github.com/rknightion/cardiscope/commit/974c5142e936b3237bb15a2a2656745fdc5fe4f9))
* share PRW 2.0 encoder across soak and demo capture tooling ([#380](https://github.com/rknightion/cardiscope/issues/380)) ([9d7da60](https://github.com/rknightion/cardiscope/commit/9d7da60cb6c50e7413207f903432b740566555dd))

## [1.1.1](https://github.com/rknightion/cardiscope/compare/v1.1.0...v1.1.1) (2026-12-23)


### Bug Fixes

* **deps:** update dependency @remotion/cli to v4.0.550 ([#242](https://github.com/rknightion/cardiscope/issues/242)) ([0e4fa97](https://github.com/rknightion/cardiscope/commit/0e4fa9712881c6dcf0ca9e26bf854390ba0f1e0c))
* **deps:** update dependency @remotion/cli to v4.0.551 ([#293](https://github.com/rknightion/cardiscope/issues/293)) ([b34b87b](https://github.com/rknightion/cardiscope/commit/b34b87b27214b2282fada9eaea0956e3659c2d71))
* **deps:** update dependency @remotion/fonts to v4.0.550 ([#243](https://github.com/rknightion/cardiscope/issues/243)) ([e0f54c0](https://github.com/rknightion/cardiscope/commit/e0f54c07811d69955a823cd2a5cc53f0af65338a))
* **deps:** update dependency @remotion/fonts to v4.0.551 ([#294](https://github.com/rknightion/cardiscope/issues/294)) ([ac799fa](https://github.com/rknightion/cardiscope/commit/ac799fa6c1f892b4ea62fdc1ca719adbbeecbfc4))
* **deps:** update dependency @remotion/media to v4.0.550 ([#244](https://github.com/rknightion/cardiscope/issues/244)) ([cc71718](https://github.com/rknightion/cardiscope/commit/cc7171888a2db7fd99ab229ff1f17ac2f50bb072))
* **deps:** update dependency @remotion/media to v4.0.551 ([#295](https://github.com/rknightion/cardiscope/issues/295)) ([12d4ea3](https://github.com/rknightion/cardiscope/commit/12d4ea3647e7a9867b083faffedd4b6a6d82f6ca))
* **deps:** update dependency @remotion/transitions to v4.0.550 ([#246](https://github.com/rknightion/cardiscope/issues/246)) ([f377486](https://github.com/rknightion/cardiscope/commit/f37748659a7f2e158f1b89bcff26f671d3d42844))
* **deps:** update dependency @remotion/transitions to v4.0.551 ([#296](https://github.com/rknightion/cardiscope/issues/296)) ([d39f86f](https://github.com/rknightion/cardiscope/commit/d39f86fe9b8292bdc17e201e3bb6abcb45a76e8d))
* **deps:** update dependency remotion to v4.0.550 ([#247](https://github.com/rknightion/cardiscope/issues/247)) ([60126e8](https://github.com/rknightion/cardiscope/commit/60126e8054353473e7e21a4a1f731daad31eab6c))
* **deps:** update dependency remotion to v4.0.551 ([#298](https://github.com/rknightion/cardiscope/issues/298)) ([63d5721](https://github.com/rknightion/cardiscope/commit/63d5721373140726117e17a73715f9ae6a81adf5))
* **deps:** update module github.com/klauspost/compress to v1.21.0 ([#252](https://github.com/rknightion/cardiscope/issues/252)) ([e5601c3](https://github.com/rknightion/cardiscope/commit/e5601c3ba8f1bb7541ef3779458996ccc4004661))

## [1.1.0](https://github.com/rknightion/cardiscope/compare/v1.0.0...v1.1.0) (2026-12-13)


### Features

* **ui:** bring Orbit to metric previews and keyboard navigation ([#232](https://github.com/rknightion/cardiscope/issues/232)) ([7c1bc23](https://github.com/rknightion/cardiscope/commit/7c1bc23e3233bd550467fb193f4105d03653d90a))


### Bug Fixes

* **deps:** build with Go 1.27.5 for GO-2026-7052/7051/7038 ([#219](https://github.com/rknightion/cardiscope/issues/219)) ([5cbc33c](https://github.com/rknightion/cardiscope/commit/5cbc33c751c5ac26793676cd8f25a0e6c549f92b))
* **deps:** update module github.com/prometheus/prometheus to v0.317.0 ([#220](https://github.com/rknightion/cardiscope/issues/220)) ([4d44330](https://github.com/rknightion/cardiscope/commit/4d4433051ddd2f9b241256725d42fd605d28ef79))
* **deps:** update module github.com/rknightion/cardiscope to v1 ([#202](https://github.com/rknightion/cardiscope/issues/202)) ([86d6cdb](https://github.com/rknightion/cardiscope/commit/86d6cdbe2224f51c6826ed163e1e96a701b75c2d))

## 1.0.0 (2026-12-09)


### ⚠ BREAKING CHANGES

* remove native TLS listener support ([#195](https://github.com/rknightion/cardiscope/issues/195))
* **api:** require If-Match revision precondition on PUT /api/v1/rules ([#158](https://github.com/rknightion/cardiscope/issues/158))
* default the workspace to 1M series (#117-E) ([#125](https://github.com/rknightion/cardiscope/issues/125))
* replace sessions with a single workspace surface (#117-A) ([#120](https://github.com/rknightion/cardiscope/issues/120))

### Features

* add overview history banner, container data dir, and combined 100k load gates ([#66](https://github.com/rknightion/cardiscope/issues/66)) ([42deb72](https://github.com/rknightion/cardiscope/commit/42deb72b09127390eac68ca91269c26c8a864c43))
* **api:** add metrics rule-outcome filter and affecting-rules attribution ([#73](https://github.com/rknightion/cardiscope/issues/73)) ([24e0cb3](https://github.com/rknightion/cardiscope/commit/24e0cb3ad132c78d8b68b8339d50ad0d9b23070e))
* **api:** require If-Match revision precondition on PUT /api/v1/rules ([#158](https://github.com/rknightion/cardiscope/issues/158)) ([ebcff14](https://github.com/rknightion/cardiscope/commit/ebcff148495957b45da720f78500f3c2b31e36da))
* **api:** snapshot export and import routes with guards and telemetry ([#18](https://github.com/rknightion/cardiscope/issues/18)-D) ([#137](https://github.com/rknightion/cardiscope/issues/137)) ([ad4cfe1](https://github.com/rknightion/cardiscope/commit/ad4cfe1d6960d9f9c6f72d77ffd5aa32d67e793b))
* **api:** surface per-metric overflow in the API, UI and summary ([#19](https://github.com/rknightion/cardiscope/issues/19) PR 2) ([#130](https://github.com/rknightion/cardiscope/issues/130)) ([fce2935](https://github.com/rknightion/cardiscope/commit/fce293563272c0d9cd8f47f4d37a3e6bd0a08146))
* **catalogue:** add RecordWithAdmissions and HasSeries seams ([#54](https://github.com/rknightion/cardiscope/issues/54)) ([986addb](https://github.com/rknightion/cardiscope/commit/986addbe1d54bf3388c859d569a9e6dd921141dc))
* **catalogue:** deterministic DPM totals and frozen catalogue ([#18](https://github.com/rknightion/cardiscope/issues/18)-A) ([#129](https://github.com/rknightion/cardiscope/issues/129)) ([d30db8c](https://github.com/rknightion/cardiscope/commit/d30db8c0bad6af32f2d8fa895f7e015be84efea0))
* **catalogue:** per-metric series cap and overflow tracking ([#19](https://github.com/rknightion/cardiscope/issues/19) PR 1) ([#128](https://github.com/rknightion/cardiscope/issues/128)) ([0731a6a](https://github.com/rknightion/cardiscope/commit/0731a6a7b10f49ed79f8b3a41b1812bd031c1b00))
* **config:** add M9/M10 history and query config seam and observer interfaces ([#51](https://github.com/rknightion/cardiscope/issues/51)) ([7a9e5cf](https://github.com/rknightion/cardiscope/commit/7a9e5cf5b12ad0cded2604eee20ab75cf83a4acc))
* **config:** reload -auth-token-file without a restart ([#159](https://github.com/rknightion/cardiscope/issues/159)) ([a4879ed](https://github.com/rknightion/cardiscope/commit/a4879edc0887ef43b54f00f95efebe75ba831f77))
* default the workspace to 1M series ([#117](https://github.com/rknightion/cardiscope/issues/117)-E) ([#125](https://github.com/rknightion/cardiscope/issues/125)) ([5894d81](https://github.com/rknightion/cardiscope/commit/5894d81da0e680a005d1073a1a3294a86284dca8))
* **emit:** add OpenTelemetry Collector and Terraform Adaptive Metrics emitters ([#101](https://github.com/rknightion/cardiscope/issues/101)) ([c205514](https://github.com/rknightion/cardiscope/commit/c205514b96a1a8bb4c4ed596b5e4dac1b477b069))
* **forward:** add ModeEnforce in-flight relabelling and Remote-Write forwarding ([#104](https://github.com/rknightion/cardiscope/issues/104)) ([ea47c63](https://github.com/rknightion/cardiscope/commit/ea47c63fecbf4da941d870fb64a0a1bc1c77ad48))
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
* remove native TLS listener support ([#195](https://github.com/rknightion/cardiscope/issues/195)) ([7041523](https://github.com/rknightion/cardiscope/commit/7041523a821340b26d2b29b38f10ffc6bb7d5753))
* **rules:** export provenance helpers, EvalWorkspace, and fix stepMayMutateName ([#53](https://github.com/rknightion/cardiscope/issues/53)) ([771db47](https://github.com/rknightion/cardiscope/commit/771db471857bb0c73b57abae4e3d46df77a1fdae))
* **scrape:** add SSRF-hardened active /metrics URL scraper ([#105](https://github.com/rknightion/cardiscope/issues/105)) ([d2c07c0](https://github.com/rknightion/cardiscope/commit/d2c07c0de7b8f00426c48aaa5563c637631bacd4))
* **snapshot:** catalogue snapshot file format, export and load ([#18](https://github.com/rknightion/cardiscope/issues/18)-B) ([#135](https://github.com/rknightion/cardiscope/issues/135)) ([f446264](https://github.com/rknightion/cardiscope/commit/f44626450b19e580d6d085f60a351d0d12e52854))
* **snapshot:** make decompressed size cap configurable ([#157](https://github.com/rknightion/cardiscope/issues/157)) ([c2460d8](https://github.com/rknightion/cardiscope/commit/c2460d82e78863a8027aae508dea27c8c0d381b5))
* **tls:** add native TLS listener support (-tls-cert, -tls-key) ([#97](https://github.com/rknightion/cardiscope/issues/97)) ([5c30c78](https://github.com/rknightion/cardiscope/commit/5c30c78f9addfafb22630a27952df5cbdc3965f1))
* **web:** export and import catalogue snapshots from the UI ([#18](https://github.com/rknightion/cardiscope/issues/18)) ([#139](https://github.com/rknightion/cardiscope/issues/139)) ([960faab](https://github.com/rknightion/cardiscope/commit/960faab149c2e2fdc2741d581816454787174272))
* **web:** implement M12 desktop workbench redesign and uPlot charting ([#74](https://github.com/rknightion/cardiscope/issues/74)) ([acadb99](https://github.com/rknightion/cardiscope/commit/acadb99b98e0dade0fa704bce652b4bdcc5ba6a8))
* **web:** vendor uPlot, self-hosted fonts, CSP font-src, and licences ([#72](https://github.com/rknightion/cardiscope/issues/72)) ([2be45ed](https://github.com/rknightion/cardiscope/commit/2be45ed06129b0d50cc6374059e5a120ca252ace))
* wire PromQL query API, /prom/ origin guard, query selfobs, and 1h history default ([#68](https://github.com/rknightion/cardiscope/issues/68)) ([2fa2014](https://github.com/rknightion/cardiscope/commit/2fa2014ae9e4b38342ca26af57df6a0e787c06b7))
* wire rolling sample history into config, session, api, selfobs, and main ([#64](https://github.com/rknightion/cardiscope/issues/64)) ([e3bb15d](https://github.com/rknightion/cardiscope/commit/e3bb15d1863e9d620b6b0fb305103a57264758a3))


### Bug Fixes

* **catalogue:** update metric DPM and histogram flag before releasing shard lock ([#43](https://github.com/rknightion/cardiscope/issues/43)) ([392ebd0](https://github.com/rknightion/cardiscope/commit/392ebd0235c8b14a5a8b9b95265f4a524a6cdf5d))
* **cmd:** close unused new connections on shutdown ([#113](https://github.com/rknightion/cardiscope/issues/113)) ([b6f3b13](https://github.com/rknightion/cardiscope/commit/b6f3b130b1ac7a58e4abe66e7c4a88d7f476d110))
* **deps:** update module github.com/prometheus/common to v0.74.0 ([#70](https://github.com/rknightion/cardiscope/issues/70)) ([5a9f821](https://github.com/rknightion/cardiscope/commit/5a9f82101de2aea2fb33e525a66ae3d6099c05da))
* **deps:** update module golang.org/x/sys to v0.51.0 ([#200](https://github.com/rknightion/cardiscope/issues/200)) ([19d58b8](https://github.com/rknightion/cardiscope/commit/19d58b819c42d5ecaafb181845e5c17439a56dd0))
* **history:** index spool scan series by localID, not a map ([#131](https://github.com/rknightion/cardiscope/issues/131)) ([34d0faf](https://github.com/rknightion/cardiscope/commit/34d0faf2615710cc483912a1b28a73812b81d80c))
* **history:** queue failed .tmp unlinks on diskEvictor during seal/coalesce abort ([#183](https://github.com/rknightion/cardiscope/issues/183)) ([7ecbf09](https://github.com/rknightion/cardiscope/commit/7ecbf098893173a3ef7f63e5b12bdc009a691310))
* **history:** synchronise sealedSegment.deleted with atomic.Bool ([#65](https://github.com/rknightion/cardiscope/issues/65)) ([eda0fea](https://github.com/rknightion/cardiscope/commit/eda0feae35d66736e4768f9071b2de35836fcd02))
* **history:** wait for spool ref release in ForceSeal ([#90](https://github.com/rknightion/cardiscope/issues/90)) ([983ac54](https://github.com/rknightion/cardiscope/commit/983ac545595aa4c275497bac226a0fda14b69c53))
* report degraded session history and reject bare Origin delimiters ([#77](https://github.com/rknightion/cardiscope/issues/77)) ([87c41f5](https://github.com/rknightion/cardiscope/commit/87c41f50a243fe20ab19bb53a77f27cc1f28aa3c))
* **soak:** align workspaceTracker monotonicity check with legal OOO retention floor ([#181](https://github.com/rknightion/cardiscope/issues/181)) ([9b76a5d](https://github.com/rknightion/cardiscope/commit/9b76a5db672c1cf8bde0982ec30f8d889c3e67e2))
* **web:** size time-series charts to inner mount width ([#80](https://github.com/rknightion/cardiscope/issues/80)) ([296da29](https://github.com/rknightion/cardiscope/commit/296da2939b2c3e2c34deda2d56622264f1d7ccbf))
* **web:** use integer px font size for uPlot chart axes on HiDPI ([#89](https://github.com/rknightion/cardiscope/issues/89)) ([152d5c1](https://github.com/rknightion/cardiscope/commit/152d5c18b0728de0e4d1c9d498f9c4c2e910d901))


### Performance

* **catalogue:** avoid the write lock when interning an existing value ([#156](https://github.com/rknightion/cardiscope/issues/156)) ([4c696ee](https://github.com/rknightion/cardiscope/commit/4c696eea7279af1c95fe38152e2c30f99738523a))
* **catalogue:** shorten Sweep shard lock hold at 1M series ([#162](https://github.com/rknightion/cardiscope/issues/162)) ([4d7634c](https://github.com/rknightion/cardiscope/commit/4d7634c8f590e19fbd2a0a930b89349310e5605c))
* **catalogue:** stop reserving max-session floors from burst lending ([#115](https://github.com/rknightion/cardiscope/issues/115)) ([22826ba](https://github.com/rknightion/cardiscope/commit/22826ba9069387196ebc8eb9d2e56d8a8b439d41))
* **emit:** parallelise drop_metric_label pass and skip unmatched metrics ([#163](https://github.com/rknightion/cardiscope/issues/163)) ([024684d](https://github.com/rknightion/cardiscope/commit/024684df775566955428f73efd2ec1cbb86cca53))
* **history:** bound 96-segment fan-in cursor memory and stop FD churn ([#118](https://github.com/rknightion/cardiscope/issues/118)) ([6b22e4a](https://github.com/rknightion/cardiscope/commit/6b22e4a95f073ee71dc1aafb1c5096dee0517596))
* **history:** bound seal memory per partition at 1M series ([#117](https://github.com/rknightion/cardiscope/issues/117)) ([#124](https://github.com/rknightion/cardiscope/issues/124)) ([08054ca](https://github.com/rknightion/cardiscope/commit/08054ca6189872b9ae3b63d37e1f184f7fc862d5))
* **history:** filter spool series without per-series allocations ([#116](https://github.com/rknightion/cardiscope/issues/116)) ([ab5ac71](https://github.com/rknightion/cardiscope/commit/ab5ac717847ea640bb64d1cc64073400689a3e7b))
* **history:** index spool blocks by metric so 1M queries skip unrelated blocks ([#110](https://github.com/rknightion/cardiscope/issues/110)) ([#134](https://github.com/rknightion/cardiscope/issues/134)) ([22cf489](https://github.com/rknightion/cardiscope/commit/22cf489f0f8ec599a221edbb8c8b3ebc3cc4a68a))
* reduce VisitSeries locking and PredictCompiled allocations for 100k budget ([#36](https://github.com/rknightion/cardiscope/issues/36)) ([a218949](https://github.com/rknightion/cardiscope/commit/a218949c248c59e2774555ee41cab4b9db766f52))
* **rules:** evaluate Predict in parallel across catalogue shards ([#117](https://github.com/rknightion/cardiscope/issues/117)-D) ([#123](https://github.com/rknightion/cardiscope/issues/123)) ([6fe5b13](https://github.com/rknightion/cardiscope/commit/6fe5b13793026f6383fde4dd9832e9de751caed2))
* **rules:** overlap the Predict fold with evaluation and copy catalogue shards in chunks ([#138](https://github.com/rknightion/cardiscope/issues/138)) ([e62bab6](https://github.com/rknightion/cardiscope/commit/e62bab66f27d87005d254bb7836e9c95ed7cf2ad))


### Refactoring

* **api:** derive the per-metric percent from the workspace config ([#155](https://github.com/rknightion/cardiscope/issues/155)) ([088d6fa](https://github.com/rknightion/cardiscope/commit/088d6facbe9961d6734033aada0296cb40a30e15))
* **limit:** extract shared CountSemaphore and BytePool with TryAcquire and ReleasePartial ([#52](https://github.com/rknightion/cardiscope/issues/52)) ([d3e84c2](https://github.com/rknightion/cardiscope/commit/d3e84c204c9ef24b34e68acc297954c4bea6aaa4))
* one history store sized for the workspace ([#117](https://github.com/rknightion/cardiscope/issues/117)-C) ([#122](https://github.com/rknightion/cardiscope/issues/122)) ([3c40d18](https://github.com/rknightion/cardiscope/commit/3c40d185fbb14e05597cc596c98e199a9826b7d1))
* remove runtime data redaction and secret scrubbing ([#34](https://github.com/rknightion/cardiscope/issues/34)) ([b6c1686](https://github.com/rknightion/cardiscope/commit/b6c1686856247883e51645dd68528dc52500bdec))
* replace per-session floors with single caps ([#117](https://github.com/rknightion/cardiscope/issues/117)-B) ([#121](https://github.com/rknightion/cardiscope/issues/121)) ([f586417](https://github.com/rknightion/cardiscope/commit/f586417349a290e30580d14ac003f55d58c479b0))
* replace sessions with a single workspace surface ([#117](https://github.com/rknightion/cardiscope/issues/117)-A) ([#120](https://github.com/rknightion/cardiscope/issues/120)) ([0f65a42](https://github.com/rknightion/cardiscope/commit/0f65a4250be4cb15bb08c8b82d65ea85aedaae61))
* **test:** rename session-era test names to workspace/store/batch terms ([#154](https://github.com/rknightion/cardiscope/issues/154)) ([e6f5e89](https://github.com/rknightion/cardiscope/commit/e6f5e895bb3beed5a8c05ce9f579742fd9945e3e))
