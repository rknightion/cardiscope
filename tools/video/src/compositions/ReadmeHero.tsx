import type React from "react";
import { TransitionSeries, linearTiming } from "@remotion/transitions";
import { fade } from "@remotion/transitions/fade";
import { FontGate } from "../components/FontGate";
import { FullscreenStage } from "../components/FullscreenStage";
import { ThemeWipeScene } from "../components/ThemeWipeScene";

export type ReadmeHeroProps = {
  readonly title: string;
};

export const ReadmeHero: React.FC<ReadmeHeroProps> = () => {
  return (
    <FontGate>
      <TransitionSeries>
        {/* 01 Overview Before (145f = 4.8s) */}
        <TransitionSeries.Sequence name="01 Overview Before" durationInFrames={145}>
          <FullscreenStage
            capture="overview-before.png"
            spotlight={{
              leftPct: 15.0,
              topPct: 40.4,
              widthPct: 83.0,
              heightPct: 7.4,
              label: "74.4% of series in just 2 metrics",
              tone: "warn",
              delayFrames: 20,
            }}
            popup={{
              eyebrow: "01 · INSPECT LIVE METRICS",
              title: "See where your active series come from",
              detail: "Counters, gauges, classic & native histograms via Remote-Write 2.0",
              metric: "2,368 series",
              tone: "warn",
              position: "bottom-right",
              delayFrames: 12,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 02 Labels Explosion (145f = 4.8s) */}
        <TransitionSeries.Sequence name="02 Labels" durationInFrames={145}>
          <FullscreenStage
            capture="labels.png"
            spotlight={{
              leftPct: 14.2,
              topPct: 14.8,
              widthPct: 50.5,
              heightPct: 4.5,
              label: "pod_uid: 640 distinct values on 1 metric",
              tone: "fail",
              delayFrames: 20,
            }}
            popup={{
              eyebrow: "02 · DIAGNOSE CARDINALITY",
              title: "Spot the exploding label in seconds",
              detail: "Every label ranked by distinct values with one-click drop actions",
              metric: "640 values",
              tone: "fail",
              position: "bottom-right",
              delayFrames: 12,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 03 Rules Preview (155f = 5.2s) */}
        <TransitionSeries.Sequence name="03 Rules" durationInFrames={155}>
          <FullscreenStage
            capture="rules.png"
            spotlight={{
              leftPct: 73.0,
              topPct: 36.2,
              widthPct: 24.5,
              heightPct: 24.5,
              label: "1,412 dropped · 798 collapsed",
              labelAlign: "right",
              tone: "ok",
              delayFrames: 20,
            }}
            popup={{
              eyebrow: "03 · PREVIEW RULES",
              title: "Test keep, drop & relabel rules safely",
              detail: "Ordered rules evaluated in memory before metrics reach a paid backend",
              metric: "2,368 → 158",
              tone: "ok",
              position: "bottom-right",
              delayFrames: 12,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 04 Overview After Rules (145f = 4.8s) */}
        <TransitionSeries.Sequence name="04 Overview After" durationInFrames={145}>
          <FullscreenStage
            capture="overview-after.png"
            spotlight={{
              leftPct: 35.5,
              topPct: 6.2,
              widthPct: 21.5,
              heightPct: 12.2,
              label: "93.3% fewer active series",
              tone: "ok",
              delayFrames: 18,
            }}
            popup={{
              eyebrow: "04 · COST SHAPE IMPACT",
              title: "Instant active & billable series preview",
              detail: "Compare Alloy relabelling against Grafana Cloud Adaptive Metrics",
              metric: "-93.3%",
              tone: "ok",
              position: "bottom-right",
              delayFrames: 12,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 05 Alloy Output (115f = 3.8s) */}
        <TransitionSeries.Sequence name="05 Output Alloy" durationInFrames={115}>
          <FullscreenStage
            capture="output-alloy.png"
            spotlight={{
              leftPct: 40.2,
              topPct: 16.5,
              widthPct: 57.2,
              heightPct: 69.5,
              label: "alloy fmt & validate checked",
              tone: "accent",
              delayFrames: 16,
            }}
            popup={{
              eyebrow: "05 · EXPORT · ALLOY",
              title: "Copy-ready Alloy blocks",
              detail: "Validated with alloy fmt · Fleet Management ready",
              tone: "accent",
              position: "bottom-left",
              delayFrames: 10,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 06 OpenTelemetry Collector Output (105f = 3.5s) */}
        <TransitionSeries.Sequence name="06 Output OTel" durationInFrames={105}>
          <FullscreenStage
            capture="output-otel.png"
            spotlight={{
              leftPct: 40.2,
              topPct: 16.5,
              widthPct: 57.2,
              heightPct: 45.2,
              label: "4 / 4 rules emitted exact",
              tone: "ok",
              delayFrames: 16,
            }}
            popup={{
              eyebrow: "05 · EXPORT · OPENTELEMETRY",
              title: "OTTL filter & transform processor YAML",
              detail: "With per-rule expressibility notes for every statement",
              metric: "otel-collector.yaml",
              tone: "accent",
              position: "bottom-right",
              delayFrames: 10,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 07 Adaptive Metrics & Terraform Output (105f = 3.5s) */}
        <TransitionSeries.Sequence name="07 Output Adaptive" durationInFrames={105}>
          <FullscreenStage
            capture="output-adaptive.png"
            spotlight={{
              leftPct: 14.8,
              topPct: 16.5,
              widthPct: 83.2,
              heightPct: 18.0,
              label: "Flags unsupported rule kinds transparently",
              tone: "warn",
              delayFrames: 16,
            }}
            popup={{
              eyebrow: "05 · EXPORT · ADAPTIVE METRICS & TERRAFORM",
              title: "Aggregation rules & canonical HCL",
              detail: "Also exports Terraform HCL and Markdown PR change summaries",
              metric: "JSON · HCL · MD",
              tone: "accent",
              position: "bottom-right",
              delayFrames: 10,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 08 Fullscreen Light -> Dark Theme Wipe & Lockup (125f = 4.2s) */}
        <TransitionSeries.Sequence name="08 Theme Wipe" durationInFrames={125}>
          <ThemeWipeScene
            fullscreen
            eyebrow="CARDISCOPE · APACHE-2.0"
            headline="Single static Go binary · Zero dependencies"
            detail="Light & dark console themes · Ephemeral in-memory workbench"
            badge="m7kni.io/cardiscope"
          />
        </TransitionSeries.Sequence>
      </TransitionSeries>
    </FontGate>
  );
};
