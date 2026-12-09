import type React from "react";
import {
  Easing,
  Interactive,
  interpolate,
  useCurrentFrame,
  useVideoConfig,
} from "remotion";
import { MONO_FONT, SANS_FONT } from "../fonts";

const TONE_ACCENT = {
  accent: "#66aecb",
  ok: "#5fae7f",
  warn: "#c9a04a",
  fail: "#d97b64",
} as const;

const FactPopupInner: React.FC<{
  readonly eyebrow: string;
  readonly title: string;
  readonly detail?: string;
  readonly metric?: string;
  readonly tone?: "accent" | "ok" | "warn" | "fail";
  readonly position?: "bottom-right" | "bottom-left" | "bottom-center";
  readonly delayFrames?: number;
  readonly style?: React.CSSProperties;
}> = ({
  eyebrow,
  title,
  detail = "",
  metric = "",
  tone = "accent",
  position = "bottom-right",
  delayFrames = 10,
  style,
}) => {
  const frame = useCurrentFrame();
  const { width, durationInFrames } = useVideoConfig();
  const s = width / 1280;
  const accent = TONE_ACCENT[tone];

  const enterOpacity = interpolate(
    frame,
    [delayFrames, delayFrames + 14],
    [0, 1],
    {
      extrapolateLeft: "clamp",
      extrapolateRight: "clamp",
      easing: Easing.bezier(0.16, 1, 0.3, 1),
    },
  );
  const exitOpacity = interpolate(
    frame,
    [Math.max(delayFrames + 20, durationInFrames - 18), durationInFrames - 4],
    [1, 0],
    {
      extrapolateLeft: "clamp",
      extrapolateRight: "clamp",
      easing: Easing.bezier(0.4, 0, 1, 1),
    },
  );
  const enterY = interpolate(frame, [delayFrames, delayFrames + 16], [16, 0], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });

  const posStyle: React.CSSProperties =
    position === "bottom-left"
      ? { bottom: Math.round(28 * s), left: Math.round(196 * s) }
      : position === "bottom-center"
        ? {
            bottom: Math.round(24 * s),
            left: "50%",
            translate: `-50% ${enterY}px`,
          }
        : { bottom: Math.round(24 * s), right: Math.round(28 * s) };

  return (
    <div
      style={{
        position: "absolute",
        ...posStyle,
        ...(position !== "bottom-center"
          ? { translate: `0px ${enterY}px` }
          : {}),
        opacity: enterOpacity * exitOpacity,
        maxWidth: Math.round(position === "bottom-left" ? 310 * s : 720 * s),
        backgroundColor: "rgba(16, 22, 24, 0.94)",
        border: `1px solid rgba(102, 174, 203, 0.28)`,
        borderLeft: `${Math.round(4 * s)}px solid ${accent}`,
        borderRadius: Math.round(10 * s),
        padding: `${Math.round(16 * s)}px ${Math.round(22 * s)}px`,
        boxShadow:
          "0 18px 44px rgba(0, 0, 0, 0.36), 0 0 0 1px rgba(0, 0, 0, 0.25)",
        display: "flex",
        alignItems: "center",
        gap: Math.round(18 * s),
        ...style,
      }}
    >
      <div style={{ display: "flex", flexDirection: "column", gap: Math.round(4 * s) }}>
        <div
          style={{
            display: "flex",
            alignItems: "center",
            gap: Math.round(10 * s),
          }}
        >
          <span
            style={{
              width: Math.round(8 * s),
              height: Math.round(8 * s),
              borderRadius: "50%",
              backgroundColor: accent,
              flexShrink: 0,
            }}
          />
          <span
            style={{
              fontFamily: MONO_FONT,
              fontSize: Math.round(13 * s),
              fontWeight: 600,
              letterSpacing: "0.11em",
              textTransform: "uppercase",
              color: accent,
            }}
          >
            {eyebrow}
          </span>
        </div>

        <div
          style={{
            fontFamily: SANS_FONT,
            fontSize: Math.round(24 * s),
            fontWeight: 700,
            color: "#eef3f6",
            letterSpacing: "-0.015em",
            lineHeight: 1.2,
          }}
        >
          {title}
        </div>

        {detail ? (
          <div
            style={{
              fontFamily: SANS_FONT,
              fontSize: Math.round(16 * s),
              fontWeight: 400,
              color: "#b7bfc3",
              lineHeight: 1.35,
            }}
          >
            {detail}
          </div>
        ) : null}
      </div>

      {metric ? (
        <div
          style={{
            marginLeft: "auto",
            padding: `${Math.round(8 * s)}px ${Math.round(14 * s)}px`,
            borderRadius: Math.round(6 * s),
            backgroundColor: "rgba(255, 255, 255, 0.06)",
            border: `1px solid ${accent}66`,
            fontFamily: MONO_FONT,
            fontSize: Math.round(17 * s),
            fontWeight: 600,
            color: "#eef3f6",
            whiteSpace: "nowrap",
            flexShrink: 0,
          }}
        >
          {metric}
        </div>
      ) : null}
    </div>
  );
};

export const FactPopup = Interactive.create({
  Component: FactPopupInner,
  layout: "none",
  schema: {
    eyebrow: { type: "string", default: "FACT", description: "Eyebrow label" },
    title: { type: "string", default: "Key fact", description: "Popup title" },
    detail: { type: "string", default: "", description: "Supporting detail" },
    metric: { type: "string", default: "", description: "Metric badge" },
  },
});
