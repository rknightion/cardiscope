import type React from "react";
import { Audio } from "@remotion/media";
import { TransitionSeries, linearTiming } from "@remotion/transitions";
import { fade } from "@remotion/transitions/fade";
import { staticFile, Track } from "remotion";
import { CaptureScene } from "../components/CaptureScene";
import { FontGate } from "../components/FontGate";
import { TitleSlate } from "../components/TitleSlate";

export type DocsRulesAndExportsProps = {
  readonly narrationAudio: string;
};

export const DocsRulesAndExports: React.FC<DocsRulesAndExportsProps> = ({
  narrationAudio,
}) => {
  return (
    <FontGate>
      <TransitionSeries>
        {/* 0.0-6.6s: "In cardiscope, one ordered rule set drives every preview number and every exported configuration." */}
        <TransitionSeries.Sequence name="01 Intro" durationInFrames={218}>
          <TitleSlate
            name="Rules title"
            kicker="CARDISCOPE · RULES & EXPORTS"
            title="Preview Once. Ship Anywhere."
            subtitle="One ordered rule set drives every cardinality estimate and every exported configuration."
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 6.6-20.7s: "Stack drop metric, drop label... Here, four rules cut active series by over 90%..." */}
        <TransitionSeries.Sequence name="02 Ordered Rules" durationInFrames={444}>
          <CaptureScene
            eyebrow="RULES"
            headline="Apply drop & relabel rules top to bottom"
            badge="2,368 → 158 (-93.3%)"
            badgeTone="ok"
            capture="rules.png"
            urlLabel="http://127.0.0.1:8080/#rules"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 44%"
            spotlight={{
              leftPct: 14.8,
              topPct: 33.5,
              widthPct: 83.2,
              heightPct: 28.0,
              label: "4 rules: 1,412 dropped · 798 collapsed",
              tone: "ok",
              delayFrames: 162,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 20.7-28.0s: "Compare the live cost shape across Grafana Alloy relabelling and Adaptive Metrics..." */}
        <TransitionSeries.Sequence name="03 Overview Impact" durationInFrames={238}>
          <CaptureScene
            eyebrow="COST SHAPE"
            headline="Compare Alloy relabelling vs Adaptive Metrics"
            badge="KEPT · COLLAPSED · DROPPED"
            badgeTone="accent"
            capture="overview-after.png"
            urlLabel="http://127.0.0.1:8080/#overview"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 16%"
            spotlight={{
              leftPct: 57.5,
              topPct: 6.2,
              widthPct: 40.8,
              heightPct: 12.2,
              label: "Live billable series projections",
              labelAlign: "right",
              tone: "accent",
              delayFrames: 22,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 28.0-32.3s: "When you are ready, switch to Output to copy validated Alloy relabel blocks," */}
        <TransitionSeries.Sequence name="04 Alloy Export" durationInFrames={149}>
          <CaptureScene
            eyebrow="OUTPUT · ALLOY"
            headline="Copy-ready Grafana Alloy prometheus.relabel"
            badge="alloy fmt validated"
            badgeTone="ok"
            capture="output-alloy.png"
            urlLabel="http://127.0.0.1:8080/#output/alloy"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 42%"
            spotlight={{
              leftPct: 40.0,
              topPct: 16.5,
              widthPct: 57.5,
              heightPct: 70.0,
              label: "prometheus.relabel \"cardiscope_drop\"",
              tone: "accent",
              delayFrames: 22,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 32.3-35.6s: "OpenTelemetry Collector processor YAML," */}
        <TransitionSeries.Sequence name="05 OTel Collector Export" durationInFrames={119}>
          <CaptureScene
            eyebrow="OUTPUT · OPENTELEMETRY"
            headline="OTTL filter & transform processor YAML"
            badge="4 / 4 exact"
            badgeTone="ok"
            capture="output-otel.png"
            urlLabel="http://127.0.0.1:8080/#output/otel"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 40%"
            spotlight={{
              leftPct: 40.0,
              topPct: 16.5,
              widthPct: 57.5,
              heightPct: 45.5,
              label: "filter/cardiscope + transform/cardiscope",
              tone: "ok",
              delayFrames: 18,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 35.6-39.8s: "Grafana Cloud Adaptive Metrics JSON with expressibility checks," */}
        <TransitionSeries.Sequence name="06 Adaptive Metrics" durationInFrames={146}>
          <CaptureScene
            eyebrow="OUTPUT · ADAPTIVE METRICS"
            headline="Expressibility checks & aggregation rules"
            badge="sum:counter"
            badgeTone="accent"
            capture="output-adaptive.png"
            urlLabel="http://127.0.0.1:8080/#output/adaptive"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 34%"
            spotlight={{
              leftPct: 14.8,
              topPct: 16.5,
              widthPct: 83.2,
              heightPct: 18.0,
              label: "Flags unsupported relabel kinds transparently",
              tone: "warn",
              delayFrames: 20,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 39.8-45.5s: "or canonical Terraform HCL ready for a pull request." + 1.5s tail */}
        <TransitionSeries.Sequence name="07 Terraform HCL" durationInFrames={171}>
          <CaptureScene
            eyebrow="OUTPUT · TERRAFORM"
            headline="Canonical grafana-adaptive-metrics_rule HCL"
            badge="terraform fmt"
            badgeTone="ok"
            capture="output-terraform.png"
            urlLabel="http://127.0.0.1:8080/#output/terraform"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 34%"
            spotlight={{
              leftPct: 40.0,
              topPct: 16.5,
              widthPct: 57.5,
              heightPct: 33.0,
              label: "Ready for GitOps pull requests",
              tone: "ok",
              delayFrames: 20,
            }}
          />
        </TransitionSeries.Sequence>
      </TransitionSeries>

      {narrationAudio ? (
        <Track name="Narration">
          <Audio
            name="Rules and exports narration"
            src={staticFile(narrationAudio)}
          />
        </Track>
      ) : null}
    </FontGate>
  );
};
