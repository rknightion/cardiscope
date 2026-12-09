import type React from "react";
import { Composition, Folder } from "remotion";
import { CardiscopeOverview } from "./compositions/CardiscopeOverview";
import { DocsQuickstartSnapshots } from "./compositions/DocsQuickstartSnapshots";
import { DocsRulesAndExports } from "./compositions/DocsRulesAndExports";
import { DocsWorkbench } from "./compositions/DocsWorkbench";
import { ReadmeHero } from "./compositions/ReadmeHero";

export const RemotionRoot: React.FC = () => {
  return (
    <>
      <Folder name="README">
        <Composition
          id="ReadmeHero"
          component={ReadmeHero}
          durationInFrames={900}
          fps={30}
          width={1280}
          height={800}
          defaultProps={{ title: "cardiscope" }}
        />
      </Folder>
      <Folder name="Overview">
        <Composition
          id="CardiscopeOverview"
          component={CardiscopeOverview}
          durationInFrames={5100}
          fps={30}
          width={1920}
          height={1080}
          defaultProps={{
            narrationAudio: "audio/higgsfield/cardiscope-overview-mixed.mp3",
          }}
        />
      </Folder>
      <Folder name="Documentation">
        <Composition
          id="DocsWorkbench"
          component={DocsWorkbench}
          durationInFrames={1215}
          fps={30}
          width={1920}
          height={1080}
          defaultProps={{
            narrationAudio: "audio/higgsfield/docs-workbench-mixed.mp3",
          }}
        />
        <Composition
          id="DocsRulesAndExports"
          component={DocsRulesAndExports}
          durationInFrames={1365}
          fps={30}
          width={1920}
          height={1080}
          defaultProps={{
            narrationAudio: "audio/higgsfield/docs-rules-exports-mixed.mp3",
          }}
        />
        <Composition
          id="DocsQuickstartSnapshots"
          component={DocsQuickstartSnapshots}
          durationInFrames={975}
          fps={30}
          width={1920}
          height={1080}
          defaultProps={{
            narrationAudio:
              "audio/higgsfield/docs-quickstart-snapshots-mixed.mp3",
          }}
        />
      </Folder>
    </>
  );
};
