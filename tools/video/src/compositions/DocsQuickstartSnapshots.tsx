import type React from "react";
import { Audio } from "@remotion/media";
import { TransitionSeries, linearTiming } from "@remotion/transitions";
import { fade } from "@remotion/transitions/fade";
import { staticFile, Track } from "remotion";
import { CaptureScene } from "../components/CaptureScene";
import { FontGate } from "../components/FontGate";
import { ThemeWipeScene } from "../components/ThemeWipeScene";
import { TitleSlate } from "../components/TitleSlate";

export type DocsQuickstartSnapshotsProps = {
  readonly narrationAudio: string;
};

export const DocsQuickstartSnapshots: React.FC<DocsQuickstartSnapshotsProps> = ({
  narrationAudio,
}) => {
  return (
    <FontGate>
      <TransitionSeries>
        {/* 0.0-9.6s: "Getting started with cardiscope takes just seconds. Launch the Docker Compose stack..." */}
        <TransitionSeries.Sequence name="01 Launch" durationInFrames={309}>
          <TitleSlate
            name="Quickstart title"
            kicker="CARDISCOPE · QUICKSTART & SNAPSHOTS"
            title="Start in 15 Seconds"
            subtitle="Run a single static binary or Docker Compose, paste any /metrics output, or share offline snapshots."
            command="docker compose up -d"
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 9.6-15.2s: "If you do not have Grafana Alloy running yet, click Paste metrics..." */}
        <TransitionSeries.Sequence name="02 Paste Metrics" durationInFrames={187}>
          <CaptureScene
            eyebrow="NO ALLOY NEEDED"
            headline="Paste any Prometheus /metrics exposition"
            badge="Up to 8 MiB"
            badgeTone="accent"
            capture="paste-modal.png"
            urlLabel="http://127.0.0.1:8080/#overview"
            zoomFrom={1.0}
            zoomTo={1.02}
            focusOrigin="50% 48%"
            spotlight={{
              leftPct: 27.6,
              topPct: 26.8,
              widthPct: 44.8,
              heightPct: 46.4,
              label: "Instant offline catalogue from text exposition",
              tone: "accent",
              delayFrames: 24,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 15.2-17.8s: "...for an instant catalogue." */}
        <TransitionSeries.Sequence name="03 Instant Catalogue" durationInFrames={97}>
          <CaptureScene
            eyebrow="CATALOGUE"
            headline="Every series & label catalogued in memory"
            badge="Ephemeral · Zero DB"
            badgeTone="ok"
            capture="overview-before.png"
            urlLabel="http://127.0.0.1:8080/#overview"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 30%"
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 17.8-24.3s: "When you need to share a review safely... download a compressed offline snapshot." */}
        <TransitionSeries.Sequence name="04 Offline Snapshots" durationInFrames={217}>
          <CaptureScene
            eyebrow="OFFLINE SNAPSHOTS"
            headline="Save & reload .ndjson.gz snapshots anywhere"
            badge="No live exporter needed"
            badgeTone="accent"
            capture="overview-after.png"
            urlLabel="http://127.0.0.1:8080/#overview"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 10%"
            spotlight={{
              leftPct: 60.8,
              topPct: 1.0,
              widthPct: 19.2,
              heightPct: 4.4,
              label: "Download or Import snapshot",
              labelAlign: "right",
              tone: "accent",
              delayFrames: 24,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 24.3-29.8s: "Reload it anywhere, preview your rules, and export the final config..." */}
        <TransitionSeries.Sequence name="05 Ship Config" durationInFrames={184}>
          <CaptureScene
            eyebrow="SHIP IT"
            headline="Export exact rules & commit to your pipeline"
            badge="Alloy · OTel · Adaptive · TF"
            badgeTone="ok"
            capture="output-alloy.png"
            urlLabel="http://127.0.0.1:8080/#output/alloy"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 38%"
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 29.8-32.5s: Outro over 1.5s music tail */}
        <TransitionSeries.Sequence name="06 Outro" durationInFrames={81}>
          <ThemeWipeScene
            eyebrow="GET STARTED"
            headline="github.com/rknightion/cardiscope"
            badge="m7kni.io/cardiscope"
          />
        </TransitionSeries.Sequence>
      </TransitionSeries>

      {narrationAudio ? (
        <Track name="Narration">
          <Audio
            name="Quickstart narration"
            src={staticFile(narrationAudio)}
          />
        </Track>
      ) : null}
    </FontGate>
  );
};
