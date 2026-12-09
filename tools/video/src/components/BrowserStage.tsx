import type React from "react";
import {
  Easing,
  Img,
  interpolate,
  staticFile,
  useCurrentFrame,
  useVideoConfig,
} from "remotion";
import { MONO_FONT, SANS_FONT } from "../fonts";

export type SpotlightRect = {
  readonly leftPct: number;
  readonly topPct: number;
  readonly widthPct: number;
  readonly heightPct: number;
  readonly label?: string;
  readonly labelAlign?: "left" | "right";
  readonly tone?: "accent" | "warn" | "ok" | "fail";
  readonly delayFrames?: number;
};

const TONE_COLOR: Record<NonNullable<SpotlightRect["tone"]>, string> = {
  accent: "#1d6a8a",
  warn: "#c9a04a",
  ok: "#2f7d4f",
  fail: "#c44536",
};

const SpotlightBox: React.FC<{ readonly spot: SpotlightRect }> = ({ spot }) => {
  const frame = useCurrentFrame();
  const { width } = useVideoConfig();
  const s = width / 1920;
  const delay = spot.delayFrames ?? 12;
  const color = TONE_COLOR[spot.tone ?? "accent"];
  const alignRight = spot.labelAlign === "right";

  const opacity = interpolate(frame, [delay, delay + 12], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const scale = interpolate(frame, [delay, delay + 14], [0.96, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.spring({ damping: 200 }),
  });

  return (
    <div
      style={{
        position: "absolute",
        left: `${spot.leftPct}%`,
        top: `${spot.topPct}%`,
        width: `${spot.widthPct}%`,
        height: `${spot.heightPct}%`,
        border: `${Math.max(2, Math.round(3 * s))}px solid ${color}`,
        borderRadius: Math.round(6 * s),
        boxShadow: `0 0 0 ${Math.round(4 * s)}px ${color}33, 0 12px 30px rgba(0,0,0,0.22)`,
        backgroundColor: `${color}12`,
        opacity,
        scale,
        pointerEvents: "none",
      }}
    >
      {spot.label ? (
        <div
          style={{
            position: "absolute",
            top: -Math.round(36 * s),
            ...(alignRight ? { right: 0 } : { left: 0 }),
            backgroundColor: color,
            color: "#ffffff",
            fontFamily: MONO_FONT,
            fontSize: Math.round(18 * s),
            fontWeight: 600,
            padding: `${Math.round(4 * s)}px ${Math.round(12 * s)}px`,
            borderRadius: Math.round(4 * s),
            whiteSpace: "nowrap",
            boxShadow: "0 4px 12px rgba(0,0,0,0.25)",
          }}
        >
          {spot.label}
        </div>
      ) : null}
    </div>
  );
};

export type BrowserStageProps = {
  readonly capture: string;
  readonly urlLabel?: string;
  readonly darkChrome?: boolean;
  readonly zoomFrom?: number;
  readonly zoomTo?: number;
  readonly focusOrigin?: string;
  readonly spotlight?: SpotlightRect;
  readonly topOffsetPx?: number;
};

export const BrowserStage: React.FC<BrowserStageProps> = ({
  capture,
  urlLabel = "http://127.0.0.1:8080/",
  darkChrome = false,
  zoomFrom = 1.0,
  zoomTo = 1.03,
  focusOrigin = "50% 40%",
  spotlight,
  topOffsetPx = 112,
}) => {
  const frame = useCurrentFrame();
  const { durationInFrames, width, height } = useVideoConfig();

  const scaleRatio = width / 1920;
  const chromeH = Math.round(38 * scaleRatio);
  const sidePad = Math.round(64 * scaleRatio);
  const bottomPad = Math.round(44 * scaleRatio);
  const topPad = Math.round(topOffsetPx * scaleRatio);

  const availW = width - sidePad * 2;
  const availH = height - topPad - bottomPad - chromeH;
  // Maintain exact 16:10 capture aspect ratio (1440x900)
  const aspect = 1440 / 900;
  let frameW = availW;
  let frameH = frameW / aspect;
  if (frameH > availH) {
    frameH = availH;
    frameW = frameH * aspect;
  }

  const enterOpacity = interpolate(frame, [0, 12], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const enterY = interpolate(frame, [0, 16], [18, 0], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const camScale = interpolate(
    frame,
    [0, Math.max(1, durationInFrames - 1)],
    [zoomFrom, zoomTo],
    {
      extrapolateLeft: "clamp",
      extrapolateRight: "clamp",
      easing: Easing.bezier(0.25, 0.1, 0.25, 1),
    },
  );

  return (
    <div
      style={{
        position: "absolute",
        left: (width - frameW) / 2,
        top: topPad + (availH - frameH) / 2,
        width: frameW,
        opacity: enterOpacity,
        translate: `0px ${enterY}px`,
        borderRadius: Math.round(12 * scaleRatio),
        overflow: "hidden",
        border: darkChrome
          ? "1px solid rgba(102, 174, 203, 0.28)"
          : "1px solid rgba(255, 255, 255, 0.18)",
        boxShadow:
          "0 28px 70px rgba(0, 0, 0, 0.45), 0 0 0 1px rgba(16, 22, 24, 0.4)",
        backgroundColor: darkChrome ? "#101618" : "#f6fafb",
      }}
    >
      {/* Clean console browser bar */}
      <div
        style={{
          height: chromeH,
          backgroundColor: darkChrome ? "#161d20" : "#192124",
          borderBottom: "1px solid rgba(255,255,255,0.08)",
          display: "flex",
          alignItems: "center",
          padding: `0 ${Math.round(16 * scaleRatio)}px`,
          gap: Math.round(10 * scaleRatio),
        }}
      >
        <div style={{ display: "flex", gap: Math.round(7 * scaleRatio) }}>
          <div
            style={{
              width: Math.round(10 * scaleRatio),
              height: Math.round(10 * scaleRatio),
              borderRadius: "50%",
              backgroundColor: "#40494e",
            }}
          />
          <div
            style={{
              width: Math.round(10 * scaleRatio),
              height: Math.round(10 * scaleRatio),
              borderRadius: "50%",
              backgroundColor: "#40494e",
            }}
          />
          <div
            style={{
              width: Math.round(10 * scaleRatio),
              height: Math.round(10 * scaleRatio),
              borderRadius: "50%",
              backgroundColor: "#66aecb",
            }}
          />
        </div>
        <div
          style={{
            marginLeft: Math.round(10 * scaleRatio),
            padding: `${Math.round(3 * scaleRatio)}px ${Math.round(12 * scaleRatio)}px`,
            borderRadius: Math.round(4 * scaleRatio),
            backgroundColor: "rgba(255,255,255,0.07)",
            color: "#b7bfc3",
            fontFamily: MONO_FONT,
            fontSize: Math.round(14 * scaleRatio),
            letterSpacing: "0.01em",
          }}
        >
          {urlLabel}
        </div>
        <div
          style={{
            marginLeft: "auto",
            display: "flex",
            alignItems: "center",
            gap: Math.round(6 * scaleRatio),
            color: "#5fae7f",
            fontFamily: SANS_FONT,
            fontSize: Math.round(13 * scaleRatio),
            fontWeight: 600,
          }}
        >
          <span
            style={{
              width: Math.round(7 * scaleRatio),
              height: Math.round(7 * scaleRatio),
              borderRadius: "50%",
              backgroundColor: "#5fae7f",
            }}
          />
          PRW 2.0 Live
        </div>
      </div>

      {/* Viewport with smooth camera zoom + optional spotlight */}
      <div
        style={{
          position: "relative",
          width: frameW,
          height: frameH,
          overflow: "hidden",
        }}
      >
        <div
          style={{
            position: "relative",
            width: "100%",
            height: "100%",
            scale: camScale,
            transformOrigin: focusOrigin,
          }}
        >
          <Img
            src={staticFile(`captures/${capture}`)}
            style={{
              width: "100%",
              height: "100%",
              objectFit: "cover",
              display: "block",
            }}
          />
          {spotlight ? <SpotlightBox spot={spotlight} /> : null}
        </div>
      </div>
    </div>
  );
};
