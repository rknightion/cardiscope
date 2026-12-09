# cardiscope video compositions

Standalone Remotion project used to generate the animated README hero and narrated documentation
videos in `docs/assets/`. It is not part of the Go binary build or CI gate.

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
npm run dev              # preview in Remotion Studio
npm run lint             # eslint + tsc
npx remotion render CardiscopeOverview out/cardiscope-overview.mp4 --license-key=free-license
```

Captured UI screenshots (`public/captures/`) and generated audio stems (`public/audio/`) are
gitignored to keep the repository lightweight. For new walkthrough narration and backing tracks,
use the [Higgsfield audio recipe](audio-generation.md).
