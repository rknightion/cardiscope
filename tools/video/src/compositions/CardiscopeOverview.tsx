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
import { FeatureCardsSlate } from "../components/FeatureCardsSlate";
import { FontGate } from "../components/FontGate";
import { HeadlineOverlay } from "../components/HeadlineOverlay";
import { ThemeWipeScene } from "../components/ThemeWipeScene";
import { TitleSlate } from "../components/TitleSlate";
import { MONO_FONT, SANS_FONT } from "../fonts";

const BeforeAfterCrossfade: React.FC = () => {
  const frame = useCurrentFrame();
  const { durationInFrames, width, height } = useVideoConfig();
  const s = width / 1920;

  const mid = Math.floor(durationInFrames * 0.48);
  const afterOpacity = interpolate(frame, [mid - 10, mid + 10], [0, 1], {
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
        name="Before after overview headline"
        eyebrow="METRIC DETAIL"
        headline={
          showAfterText
            ? "After rules: 120 gauge series collapse to 10"
            : "Compare live history before and after rules"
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

export type CardiscopeOverviewProps = {
  readonly narrationAudio: string;
};

/**
 * Flagship 2m50s product overview ("one video that rules them all").
 * 17 scenes with 16 x 20f fade transitions (320f overlap) = 5,100 frames (170.0s),
 * synced to word-level timestamps from audio/higgsfield/cardiscope-overview-voice.mp3.
 */
export const CardiscopeOverview: React.FC<CardiscopeOverviewProps> = ({
  narrationAudio,
}) => {
  return (
    <FontGate>
      <TransitionSeries>
        {/* 01 Opening Hook & Elevator Pitch (0:00.0 - 0:15.5) */}
        <TransitionSeries.Sequence name="01 Intro Pitch" durationInFrames={486}>
          <TitleSlate
            name="Overview intro slate"
            kicker="CARDISCOPE · OPEN SOURCE · APACHE-2.0"
            title="Preview Cardinality Before You Pay For It"
            subtitle="A single static Go binary with an embedded workbench for Prometheus Remote-Write streams, drop rules, and multi-backend config export."
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 02 Four Ingest Paths (0:15.5 - 0:24.5) */}
        <TransitionSeries.Sequence name="02 Ingest Paths" durationInFrames={289}>
          <FeatureCardsSlate
            kicker="INGEST · ZERO SETUP FRICTION"
            headline="Bring metrics in however you work today"
            subtitle="Point an existing pipeline at cardiscope or inspect a single exporter in seconds."
            cards={[
              {
                tag: "REMOTE-WRITE 2.0 & 1.0",
                title: "Live collector streams",
                body: "Receive streams from Grafana Alloy or Prometheus at POST /api/v1/write, including native histograms and exemplars.",
                tone: "accent",
              },
              {
                tag: "TEXT EXPOSITION",
                title: "Paste /metrics snapshots",
                body: "No collector handy? Paste raw Prometheus or OpenMetrics text directly in the UI for an instant catalogue.",
                tone: "ok",
              },
              {
                tag: "OPT-IN SCRAPER & SNAPSHOTS",
                title: "Scrape or review offline",
                body: "Enable an allowlisted active scraper, or import a compressed .ndjson.gz snapshot captured from another cluster.",
                tone: "warn",
              },
            ]}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 03 Paste Metrics Modal (0:24.5 - 0:35.1) */}
        <TransitionSeries.Sequence name="03 Paste Metrics" durationInFrames={338}>
          <CaptureScene
            eyebrow="INSTANT START"
            headline="Paste any /metrics endpoint - no collector needed"
            badge="Up to 8 MiB"
            badgeTone="accent"
            capture="paste-modal.png"
            urlLabel="http://127.0.0.1:8080/#overview"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 48%"
            spotlight={{
              leftPct: 27.6,
              topPct: 26.8,
              widthPct: 44.8,
              heightPct: 46.4,
              label: "Prometheus 0.0.4 & OpenMetrics 1.0",
              tone: "accent",
              delayFrames: 45,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 04 Live Overview Catalogue (0:35.1 - 0:50.9) */}
        <TransitionSeries.Sequence name="04 Overview Catalogue" durationInFrames={494}>
          <CaptureScene
            eyebrow="OVERVIEW"
            headline="Every metric type catalogued live in memory"
            badge="2,368 series · 9 metrics"
            badgeTone="warn"
            capture="overview-before.png"
            urlLabel="http://127.0.0.1:8080/#overview"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 42%"
            spotlight={{
              leftPct: 15.0,
              topPct: 40.4,
              widthPct: 83.0,
              heightPct: 7.4,
              label: "74.4% of active series in just 2 metrics",
              tone: "warn",
              delayFrames: 345,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 05 Labels Explosion Diagnosis (0:50.9 - 1:05.3) */}
        <TransitionSeries.Sequence name="05 Labels Explosion" durationInFrames={453}>
          <CaptureScene
            eyebrow="LABELS"
            headline="Rank every label to isolate cardinality explosions"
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
              label: "pod_uid: 640 distinct values on 1 metric",
              tone: "fail",
              delayFrames: 235,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 06 Rules Workbench (1:05.3 - 1:21.7) */}
        <TransitionSeries.Sequence name="06 Rules Workbench" durationInFrames={511}>
          <CaptureScene
            eyebrow="RULES"
            headline="Stack keep, drop & relabel rules with dry runs"
            badge="2,368 → 158 (-93.3%)"
            badgeTone="ok"
            capture="rules.png"
            urlLabel="http://127.0.0.1:8080/#rules"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 44%"
            spotlight={{
              leftPct: 73.0,
              topPct: 36.2,
              widthPct: 24.5,
              heightPct: 24.5,
              label: "1,412 dropped · 798 collapsed",
              labelAlign: "right",
              tone: "ok",
              delayFrames: 235,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 07 Overview Cost-Shape Impact (1:21.7 - 1:28.8) */}
        <TransitionSeries.Sequence name="07 Cost Shape Impact" durationInFrames={234}>
          <CaptureScene
            eyebrow="COST SHAPE"
            headline="Live billable series for Alloy & Adaptive Metrics"
            badge="93.3% fewer series"
            badgeTone="ok"
            capture="overview-after.png"
            urlLabel="http://127.0.0.1:8080/#overview"
            zoomFrom={1.0}
            zoomTo={1.015}
            focusOrigin="50% 18%"
            spotlight={{
              leftPct: 35.5,
              topPct: 6.2,
              widthPct: 62.8,
              heightPct: 12.2,
              label: "Instant active & billable projections",
              labelAlign: "right",
              tone: "ok",
              delayFrames: 30,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 08 Native Histograms & Exemplars (1:28.8 - 1:35.8) */}
        <TransitionSeries.Sequence name="08 Native Histograms" durationInFrames={230}>
          <CaptureScene
            eyebrow="METRIC DETAIL"
            headline="Native histogram p95 curves, buckets & exemplars"
            badge="Schema 2 · Local history"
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
              label: "histogram_quantile(0.95, ...) over rolling history",
              tone: "accent",
              delayFrames: 45,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 09 Before & After Charts (1:35.8 - 1:39.9) */}
        <TransitionSeries.Sequence name="09 Before & After Charts" durationInFrames={142}>
          <BeforeAfterCrossfade />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 10 Local PromQL Explore & Grafana API (1:39.9 - 1:50.7) */}
        <TransitionSeries.Sequence name="10 Explore & PromQL API" durationInFrames={345}>
          <CaptureScene
            eyebrow="EXPLORE & PROMQL API"
            headline="Query local history or point Grafana at cardiscope"
            badge="/api/v1/prom · rule_mode=after"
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
              label: "Zero remote backend queries",
              tone: "ok",
              delayFrames: 24,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 11 Export: Alloy (1:50.7 - 1:56.8) */}
        <TransitionSeries.Sequence name="11 Export Alloy" durationInFrames={203}>
          <CaptureScene
            eyebrow="EXPORT · ALLOY"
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
              delayFrames: 95,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 12 Export: OpenTelemetry Collector (1:56.8 - 2:00.4) */}
        <TransitionSeries.Sequence name="12 Export OTel" durationInFrames={129}>
          <CaptureScene
            eyebrow="EXPORT · OPENTELEMETRY"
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

        {/* 13 Export: Adaptive Metrics (2:00.4 - 2:05.2) */}
        <TransitionSeries.Sequence name="13 Export Adaptive" durationInFrames={164}>
          <CaptureScene
            eyebrow="EXPORT · ADAPTIVE METRICS"
            headline="JSON rules with transparent expressibility checks"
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
              label: "Flags unsupported rule kinds clearly",
              tone: "warn",
              delayFrames: 24,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 14 Export: Terraform & Markdown (2:05.2 - 2:11.4) */}
        <TransitionSeries.Sequence name="14 Export Terraform" durationInFrames={204}>
          <CaptureScene
            eyebrow="EXPORT · TERRAFORM & MARKDOWN"
            headline="Canonical HCL & Markdown change summaries"
            badge="terraform fmt · PR ready"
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
              label: "grafana-adaptive-metrics_rule resources",
              tone: "ok",
              delayFrames: 20,
            }}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 15 Safe Operations: Forwarding, Snapshots & Ephemeral Security (2:11.4 - 2:33.6) */}
        <TransitionSeries.Sequence name="15 Safe Operations" durationInFrames={687}>
          <FeatureCardsSlate
            kicker="BUILT FOR SAFE PRODUCTION WORKFLOWS"
            headline="Preview-first, offline-capable, and ephemeral by design"
            subtitle="Designed to inspect real cardinality safely without becoming another stateful database to run."
            cardDelays={[15, 215, 380]}
            cards={[
              {
                tag: "OPT-IN FORWARDING",
                title: "Preview first, enforce when ready",
                body: "Starts in preview-only mode so exploratory traffic never leaks downstream. Toggle live rule enforcement only when you choose.",
                tone: "accent",
              },
              {
                tag: "OFFLINE SNAPSHOTS",
                title: "Review without live clusters",
                body: "Export compressed .ndjson.gz catalogue snapshots and reload them in any cardiscope instance to test rules asynchronously.",
                tone: "ok",
              },
              {
                tag: "EPHEMERAL & BOUNDED",
                title: "Wiped clean on restart",
                body: "Bounded memory and local scratch disk only. Cardiscope's own logs and telemetry stay free of raw label values and credentials.",
                tone: "warn",
              },
            ]}
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 16 Theme Wipe (2:33.6 - 2:38.6) */}
        <TransitionSeries.Sequence name="16 Theme Wipe" durationInFrames={169}>
          <ThemeWipeScene
            eyebrow="LIGHT & DARK CONSOLE"
            headline="Honours prefers-color-scheme with AA contrast"
            badge="Zero runtime dependencies"
          />
        </TransitionSeries.Sequence>

        <TransitionSeries.Transition
          presentation={fade()}
          timing={linearTiming({ durationInFrames: 20 })}
        />

        {/* 17 Closing CTA (2:38.6 - 2:50.0, covers 167.6s final word + 1.5s music tail) */}
        <TransitionSeries.Sequence name="17 Closing CTA" durationInFrames={342}>
          <TitleSlate
            name="Overview closing slate"
            kicker="OPEN SOURCE · APACHE-2.0"
            title="Start in 15 Seconds"
            subtitle="Stream live metrics, cut runaway cardinality, and ship exact rules before they reach a paid backend."
            command="docker compose up -d"
          />
        </TransitionSeries.Sequence>
      </TransitionSeries>

      {narrationAudio ? (
        <Track name="Narration">
          <Audio
            name="Cardiscope overview narration"
            src={staticFile(narrationAudio)}
          />
        </Track>
      ) : null}
    </FontGate>
  );
};
