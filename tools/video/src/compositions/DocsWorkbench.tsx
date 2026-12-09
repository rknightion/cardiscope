import type React from "react";
import { Audio } from "@remotion/media";
import { TransitionSeries, linearTiming } from "@remotion/transitions";
import { fade } from "@remotion/transitions/fade";
import {
  Easing,
  Img,
  interpolate,
  staticFile,
  Track,
  useCurrentFrame,
  useVideoConfig,
} from "remotion";
import { Backdrop } from "../components/Backdrop";
import { CaptureScene } from "../components/CaptureScene";
import { FontGate } from "../components/FontGate";
import { HeadlineOverlay } from "../components/HeadlineOverlay";
import { ThemeWipeScene } from "../components/ThemeWipeScene";
import { TitleSlate } from "../components/TitleSlate";
import { MONO_FONT, SANS_FONT } from "../fonts";

const BeforeAfterChartScene: React.FC = () => {
  const frame = useCurrentFrame();
  const { durationInFrames, width, height } = useVideoConfig();
  const s = width / 1920;

  const mid = Math.floor(durationInFrames * 0.45);
  const afterOpacity = interpolate(frame, [mid - 9, mid + 9], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.4, 0, 0.2, 1),
  });
  const showAfterText = frame >= mid;

  const chromeH = Math.round(38 * s);
  const sidePad = Math.round(64 * s);
  const bottomPad = Math.round(44 * s);
  const topPad = Math.round(112 * s);
  const availW = width - sidePad * 2;
  const availH = height - topPad - bottomPad - chromeH;
  const aspect = 1440 / 900;
  let frameW = availW;
  let frameH = frameW / aspect;
  if (frameH > availH) {
    frameH = availH;
    frameW = frameH * aspect;
  }

  return (
    <Backdrop mode="dark">
      <HeadlineOverlay
        name="Before after headline"
        eyebrow="METRIC DETAIL"
        headline={
          showAfterText
            ? "After rules: 120 series collapse to 10"
            : "Compare live rates before and after rules"
        }
        badge={showAfterText ? "After rules · 10 series" : "Before rules · 120 series"}
        badgeTone={showAfterText ? "ok" : "warn"}
      />
      <div
        style={{
          position: "absolute",
          left: (width - frameW) / 2,
          top: topPad + (availH - frameH) / 2,
          width: frameW,
          borderRadius: Math.round(12 * s),
          overflow: "hidden",
          border: "1px solid rgba(255, 255, 255, 0.18)",
          boxShadow: "0 28px 70px rgba(0, 0, 0, 0.45)",
          backgroundColor: "#f6fafb",
        }}
      >
        <div
          style={{
            height: chromeH,
            backgroundColor: "#192124",
            borderBottom: "1px solid rgba(255,255,255,0.08)",
            display: "flex",
            alignItems: "center",
            padding: `0 ${Math.round(16 * s)}px`,
            gap: Math.round(10 * s),
          }}
        >
          <div style={{ display: "flex", gap: Math.round(7 * s) }}>
            <div style={{ width: Math.round(10 * s), height: Math.round(10 * s), borderRadius: "50%", backgroundColor: "#40494e" }} />
            <div style={{ width: Math.round(10 * s), height: Math.round(10 * s), borderRadius: "50%", backgroundColor: "#40494e" }} />
            <div style={{ width: Math.round(10 * s), height: Math.round(10 * s), borderRadius: "50%", backgroundColor: "#66aecb" }} />
          </div>
          <div
            style={{
              marginLeft: Math.round(10 * s),
              padding: `${Math.round(3 * s)}px ${Math.round(12 * s)}px`,
              borderRadius: Math.round(4 * s),
              backgroundColor: "rgba(255,255,255,0.07)",
              color: "#b7bfc3",
              fontFamily: MONO_FONT,
              fontSize: Math.round(14 * s),
            }}
          >
            http://127.0.0.1:8080/#metric/queue_depth_messages
          </div>
          <div
            style={{
              marginLeft: "auto",
              color: "#5fae7f",
              fontFamily: SANS_FONT,
              fontSize: Math.round(13 * s),
              fontWeight: 600,
            }}
          >
            PRW 2.0 Live
          </div>
        </div>
        <div style={{ position: "relative", width: frameW, height: frameH }}>
          <Img
            src={staticFile("captures/metric-detail-before.png")}
            style={{
              position: "absolute",
              inset: 0,
              width: "100%",
              height: "100%",
              objectFit: "cover",
            }}
          />
          <Img
            src={staticFile("captures/metric-detail-after.png")}
            style={{
              position: "absolute",
              inset: 0,
              width: "100%",
              height: "100%",
              objectFit: "cover",
              opacity: afterOpacity,
            }}
          />
        </div>
      </div>
    </Backdrop>
  );
};

export type DocsWorkbenchProps = {
  readonly narrationAudio: string;
};

export const DocsWorkbench: React.FC<DocsWorkbenchProps> = ({
  narrationAudio,
}) => {
  return (
    <FontGate>
      <TransitionSeries>
        {/* 0.0-2.1s: "Meet the cardiscope workbench." */}
        <TransitionSeries.Sequence name="01 Intro" durationInFrames={84}>
          <TitleSlate
            name="Workbench title"
            kicker="CARDISCOPE · DOCUMENTATION"
            title="The Workbench"
            subtitle="Inspect live Prometheus Remote-Write streams, isolate cardinality explosions, and query local sample history."
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 2.1-15.6s: "Point Grafana Alloy ... Overview: counters, gauges, classic & native histograms" */}
        <TransitionSeries.Sequence name="02 Overview" durationInFrames={423}>
          <CaptureScene
            eyebrow="OVERVIEW"
            headline="Live counters, gauges, classic & native histograms"
            badge="2,368 series · 9 metrics"
            badgeTone="accent"
            capture="overview-before.png"
            urlLabel="http://127.0.0.1:8080/#overview"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 42%"
            spotlight={{
              leftPct: 14.5,
              topPct: 40.0,
              widthPct: 45.0,
              heightPct: 24.5,
              label: "counter · histogram · histogram · native · gauge",
              tone: "accent",
              delayFrames: 240,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 15.6-25.3s: "Open Labels ... Here, pod_uid carries 640 distinct values" */}
        <TransitionSeries.Sequence name="03 Labels" durationInFrames={313}>
          <CaptureScene
            eyebrow="LABELS"
            headline="Rank every label by distinct values"
            badge="pod_uid · 640 values"
            badgeTone="warn"
            capture="labels.png"
            urlLabel="http://127.0.0.1:8080/#labels"
            zoomFrom={1.0}
            zoomTo={1.02}
            focusOrigin="50% 24%"
            spotlight={{
              leftPct: 14.2,
              topPct: 14.8,
              widthPct: 50.5,
              heightPct: 4.5,
              label: "640 distinct values on 1 metric",
              tone: "fail",
              delayFrames: 118,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 25.3-29.0s: "Click any metric for its full history, native histogram buckets..." */}
        <TransitionSeries.Sequence name="04 Native Histograms" durationInFrames={130}>
          <CaptureScene
            eyebrow="METRIC DETAIL"
            headline="Native histogram p95 latency & bucket schema"
            badge="Schema 2 · Exemplars"
            badgeTone="accent"
            capture="metric-detail-native-hist.png"
            urlLabel="http://127.0.0.1:8080/#metric/http_request_duration_seconds"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 46%"
            spotlight={{
              leftPct: 14.8,
              topPct: 37.5,
              widthPct: 83.2,
              heightPct: 33.0,
              label: "histogram_quantile(0.95, ...) over local history",
              tone: "accent",
              delayFrames: 18,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 29.0-31.4s: "...and before-and-after rule charts." */}
        <TransitionSeries.Sequence name="05 Before & After Charts" durationInFrames={92}>
          <BeforeAfterChartScene />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 31.4-37.8s: "Switch to Explore to run PromQL directly over local sample history..." */}
        <TransitionSeries.Sequence name="06 Explore PromQL" durationInFrames={212}>
          <CaptureScene
            eyebrow="EXPLORE"
            headline="Run PromQL locally - zero backend queries"
            badge="32 ms · After rules"
            badgeTone="ok"
            capture="explore.png"
            urlLabel="http://127.0.0.1:8080/#explore"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 42%"
            spotlight={{
              leftPct: 14.8,
              topPct: 8.2,
              widthPct: 83.2,
              heightPct: 11.0,
              label: "sum by (service) (rate(api_gateway_requests_total[5m]))",
              tone: "ok",
              delayFrames: 24,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 37.8-40.5s: Light/Dark Theme Outro over 1.5s music tail */}
        <TransitionSeries.Sequence name="07 Theme Outro" durationInFrames={81}>
          <ThemeWipeScene
            eyebrow="WORKBENCH"
            headline="Light & dark console themes · Ephemeral local state"
            badge="m7kni.io/cardiscope"
          />
        </TransitionSeries.Sequence>
      </TransitionSeries>

      {narrationAudio ? (
        <Track name="Narration">
          <Audio
            name="Workbench narration"
            src={staticFile(narrationAudio)}
          />
        </Track>
      ) : null}
    </FontGate>
  );
};
