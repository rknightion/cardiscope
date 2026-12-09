import type React from "react";
import {
  AbsoluteFill,
  Easing,
  Img,
  interpolate,
  staticFile,
  useCurrentFrame,
  useVideoConfig,
} from "remotion";
import { MONO_FONT } from "../fonts";
import type { SpotlightRect } from "./BrowserStage";
import { FactPopup } from "./FactPopup";

const TONE_COLOR: Record<NonNullable<SpotlightRect["tone"]>, string> = {
  accent: "#1d6a8a",
  warn: "#c9a04a",
  ok: "#2f7d4f",
  fail: "#c44536",
};

const FullscreenSpotlight: React.FC<{ readonly spot: SpotlightRect }> = ({
  spot,
}) => {
  const frame = useCurrentFrame();
  const { width, durationInFrames } = useVideoConfig();
  const s = width / 1280;
  const delay = spot.delayFrames ?? 18;
  const color = TONE_COLOR[spot.tone ?? "accent"];
  const alignRight = spot.labelAlign === "right";

  const enterOpacity = interpolate(frame, [delay, delay + 14], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const exitOpacity = interpolate(
    frame,
    [Math.max(delay + 20, durationInFrames - 20), durationInFrames - 4],
    [1, 0],
    {
      extrapolateLeft: "clamp",
      extrapolateRight: "clamp",
      easing: Easing.bezier(0.4, 0, 1, 1),
    },
  );
  const scale = interpolate(frame, [delay, delay + 16], [0.97, 1], {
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
        border: `${Math.max(2, Math.round(2.5 * s))}px solid ${color}`,
        borderRadius: Math.round(6 * s),
        boxShadow: `0 0 0 ${Math.round(4 * s)}px ${color}33, 0 10px 26px rgba(0,0,0,0.18)`,
        backgroundColor: `${color}12`,
        opacity: enterOpacity * exitOpacity,
        scale,
        pointerEvents: "none",
      }}
    >
      {spot.label ? (
        <div
          style={{
            position: "absolute",
            top: -Math.round(30 * s),
            ...(alignRight ? { right: 0 } : { left: 0 }),
            backgroundColor: color,
            color: "#ffffff",
            fontFamily: MONO_FONT,
            fontSize: Math.round(13.5 * s),
            fontWeight: 600,
            padding: `${Math.round(3 * s)}px ${Math.round(10 * s)}px`,
            borderRadius: Math.round(4 * s),
            whiteSpace: "nowrap",
            boxShadow: "0 4px 12px rgba(0,0,0,0.22)",
          }}
        >
          {spot.label}
        </div>
      ) : null}
    </div>
  );
};

export type FullscreenStageProps = {
  readonly capture: string;
  readonly spotlight?: SpotlightRect;
  readonly popup?: {
    readonly eyebrow: string;
    readonly title: string;
    readonly detail?: string;
    readonly metric?: string;
    readonly tone?: "accent" | "ok" | "warn" | "fail";
    readonly position?: "bottom-right" | "bottom-left" | "bottom-center";
    readonly delayFrames?: number;
  };
};

export const FullscreenStage: React.FC<FullscreenStageProps> = ({
  capture,
  spotlight,
  popup,
}) => {
  return (
    <AbsoluteFill style={{ backgroundColor: "#eef3f6", overflow: "hidden" }}>
      <Img
        src={staticFile(`captures/${capture}`)}
        style={{
          width: "100%",
          height: "100%",
          objectFit: "cover",
          display: "block",
        }}
      />
      {spotlight ? <FullscreenSpotlight spot={spotlight} /> : null}
      {popup ? (
        <FactPopup
          name="Fact popup"
          eyebrow={popup.eyebrow}
          title={popup.title}
          detail={popup.detail}
          metric={popup.metric}
          tone={popup.tone}
          position={popup.position}
          delayFrames={popup.delayFrames}
        />
      ) : null}
    </AbsoluteFill>
  );
};
