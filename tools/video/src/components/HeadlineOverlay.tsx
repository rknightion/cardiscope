import type React from "react";
import {
  Easing,
  Interactive,
  interpolate,
  useCurrentFrame,
  useVideoConfig,
} from "remotion";
import { MONO_FONT, SANS_FONT } from "../fonts";

const HeadlineOverlayInner: React.FC<{
  readonly eyebrow: string;
  readonly headline: string;
  readonly badge?: string;
  readonly badgeTone?: "accent" | "ok" | "warn";
  readonly style?: React.CSSProperties;
}> = ({ eyebrow, headline, badge = "", badgeTone = "accent", style }) => {
  const frame = useCurrentFrame();
  const { width } = useVideoConfig();
  const s = width / 1920;

  const opacity = interpolate(frame, [0, 12], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const slideY = interpolate(frame, [0, 14], [-10, 0], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });

  const badgeBg =
    badgeTone === "ok"
      ? "rgba(47, 125, 79, 0.22)"
      : badgeTone === "warn"
        ? "rgba(201, 160, 74, 0.22)"
        : "rgba(102, 174, 203, 0.2)";
  const badgeBorder =
    badgeTone === "ok"
      ? "#5fae7f"
      : badgeTone === "warn"
        ? "#c9a04a"
        : "#66aecb";

  return (
    <div
      style={{
        position: "absolute",
        top: Math.round(26 * s),
        left: Math.round(64 * s),
        right: Math.round(64 * s),
        display: "flex",
        alignItems: "center",
        justifyContent: "space-between",
        gap: Math.round(24 * s),
        opacity,
        translate: `0px ${slideY}px`,
        ...style,
      }}
    >
      <div style={{ display: "flex", alignItems: "baseline", gap: Math.round(18 * s) }}>
        <span
          style={{
            fontFamily: MONO_FONT,
            fontSize: Math.round(18 * s),
            fontWeight: 600,
            letterSpacing: "0.12em",
            textTransform: "uppercase",
            color: "#66aecb",
            backgroundColor: "rgba(29, 106, 138, 0.22)",
            border: "1px solid rgba(102, 174, 203, 0.35)",
            padding: `${Math.round(5 * s)}px ${Math.round(12 * s)}px`,
            borderRadius: Math.round(4 * s),
            whiteSpace: "nowrap",
          }}
        >
          {eyebrow}
        </span>
        <span
          style={{
            fontFamily: SANS_FONT,
            fontSize: Math.round(38 * s),
            fontWeight: 700,
            color: "#eef3f6",
            letterSpacing: "-0.02em",
            lineHeight: 1.1,
          }}
        >
          {headline}
        </span>
      </div>

      {badge ? (
        <div
          style={{
            fontFamily: MONO_FONT,
            fontSize: Math.round(22 * s),
            fontWeight: 600,
            color: "#eef3f6",
            backgroundColor: badgeBg,
            border: `1.5px solid ${badgeBorder}`,
            padding: `${Math.round(8 * s)}px ${Math.round(16 * s)}px`,
            borderRadius: Math.round(6 * s),
            whiteSpace: "nowrap",
          }}
        >
          {badge}
        </div>
      ) : null}
    </div>
  );
};

export const HeadlineOverlay = Interactive.create({
  Component: HeadlineOverlayInner,
  layout: "none",
  schema: {
    eyebrow: { type: "string", default: "STEP", description: "Eyebrow pill" },
    headline: { type: "string", default: "Headline", description: "Headline" },
    badge: { type: "string", default: "", description: "Metric badge" },
  },
});
