# cardiscope video compositions

Standalone Remotion project used to generate the animated README hero and narrated documentation
videos in `docs/assets/`. CI runs `just video-check` when files in `tools/video/` change. The video
project is not part of the Go binary build.

## Compositions

- `ReadmeHero` (`1280×800`, 30 s, silent loop): fullscreen workbench tour rendered to
  `docs/assets/readme-hero.gif`.
- `CardiscopeOverview` (`1920×1080`, 2 min 50 s): flagship narrated introduction rendered to
  `docs/assets/videos/cardiscope-overview.mp4`.
- `DocsWorkbench` (`1920×1080`, 40.5 s): Workbench tour rendered to
  `docs/assets/videos/docs-workbench.mp4`.
- `DocsRulesAndExports` (`1920×1080`, 45.5 s): Rules and multi-backend exports tour rendered to
  `docs/assets/videos/docs-rules-exports.mp4`.
- `DocsQuickstartSnapshots` (`1920×1080`, 32.5 s): Quickstart, Paste metrics, and offline snapshots
  tour rendered to `docs/assets/videos/docs-quickstart-snapshots.mp4`.

## Usage

```bash
cd tools/video
npm install
npm run capture          # build cardiscope, seed demo data, and capture all 14 UI PNGs into public/captures/
npm run dev              # preview in Remotion Studio
npm run lint             # eslint + tsc
npx remotion render ReadmeHero out/readme-hero.mp4 --license-key=free-license
npx remotion render CardiscopeOverview out/cardiscope-overview.mp4 --license-key=free-license
```

Captured UI screenshots (`public/captures/`) and generated audio stems (`public/audio/`) are
gitignored to keep the repository lightweight:

- **UI captures (`public/captures/`):** run `npm run capture` from `tools/video/` (requires Go and
  Node.js 22.13+; uses Remotion's bundled headless Chromium or `CHROME_BIN`). It builds an ephemeral
  `cardiscope` binary, seeds realistic counters, gauges, classic histograms, and PRW 2.0 native
  histograms with exemplars via `capture/seed_demo.go`, and writes all 14 retina screenshots.
- **Narration and music (`public/audio/higgsfield/`):** required by the four narrated compositions
  (`CardiscopeOverview`, `DocsWorkbench`, `DocsRulesAndExports`, and `DocsQuickstartSnapshots`);
  follow the [Higgsfield audio recipe](audio-generation.md). `ReadmeHero` is silent and renders
  with `npm run capture` alone.
