import type React from "react";
import {
  Easing,
  Interactive,
  interpolate,
  useCurrentFrame,
  useVideoConfig,
} from "remotion";
import { MONO_FONT, SANS_FONT } from "../fonts";
import { Backdrop } from "./Backdrop";

const TitleSlateInner: React.FC<{
  readonly kicker: string;
  readonly title: string;
  readonly subtitle: string;
  readonly command?: string;
}> = ({ kicker, title, subtitle, command = "" }) => {
  const frame = useCurrentFrame();
  const { width } = useVideoConfig();
  const s = width / 1920;

  const titleOpacity = interpolate(frame, [0, 14], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const titleY = interpolate(frame, [0, 16], [24, 0], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const subOpacity = interpolate(frame, [8, 22], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const cmdOpacity = interpolate(frame, [16, 30], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });

  return (
    <Backdrop mode="dark">
      <div
        style={{
          position: "absolute",
          inset: 0,
          display: "flex",
          flexDirection: "column",
          justifyContent: "center",
          alignItems: "center",
          padding: `${Math.round(100 * s)}px ${Math.round(140 * s)}px`,
          textAlign: "center",
        }}
      >
        {/* Brand emblem + kicker */}
        <div
          style={{
            display: "flex",
            alignItems: "center",
            gap: Math.round(14 * s),
            marginBottom: Math.round(28 * s),
            opacity: titleOpacity,
          }}
        >
          <div
            style={{
              width: Math.round(22 * s),
              height: Math.round(22 * s),
              borderRadius: "50%",
              backgroundColor: "#1d6a8a",
              boxShadow: "0 0 0 6px rgba(102, 174, 203, 0.25)",
            }}
          />
          <span
            style={{
              fontFamily: MONO_FONT,
              fontSize: Math.round(24 * s),
              fontWeight: 600,
              letterSpacing: "0.14em",
              textTransform: "uppercase",
              color: "#66aecb",
            }}
          >
            {kicker}
          </span>
        </div>

        {/* Main headline */}
        <h1
          style={{
            margin: 0,
            fontFamily: SANS_FONT,
            fontSize: Math.round(108 * s),
            fontWeight: 800,
            letterSpacing: "-0.03em",
            lineHeight: 1.04,
            color: "#eef3f6",
            opacity: titleOpacity,
            translate: `0px ${titleY}px`,
            maxWidth: Math.round(1500 * s),
          }}
        >
          {title}
        </h1>

        {/* Subtitle */}
        <p
          style={{
            margin: `${Math.round(28 * s)}px 0 0`,
            fontFamily: SANS_FONT,
            fontSize: Math.round(44 * s),
            fontWeight: 400,
            lineHeight: 1.35,
            color: "#b7bfc3",
            maxWidth: Math.round(1320 * s),
            opacity: subOpacity,
          }}
        >
          {subtitle}
        </p>

        {/* Optional CLI command pill */}
        {command ? (
          <div
            style={{
              marginTop: Math.round(46 * s),
              padding: `${Math.round(18 * s)}px ${Math.round(32 * s)}px`,
              borderRadius: Math.round(8 * s),
              backgroundColor: "#161d20",
              border: "1px solid rgba(102, 174, 203, 0.35)",
              fontFamily: MONO_FONT,
              fontSize: Math.round(28 * s),
              color: "#e1e5e8",
              boxShadow: "0 16px 40px rgba(0,0,0,0.4)",
              opacity: cmdOpacity,
            }}
          >
            <span style={{ color: "#66aecb", marginRight: Math.round(14 * s) }}>
              $
            </span>
            {command}
          </div>
        ) : null}
      </div>
    </Backdrop>
  );
};

export const TitleSlate = Interactive.create({
  Component: TitleSlateInner,
  layout: "absolute-fill",
  schema: {
    kicker: { type: "string", default: "CARDISCOPE", description: "Kicker" },
    title: { type: "string", default: "cardiscope", description: "Title" },
    subtitle: { type: "string", default: "", description: "Subtitle" },
    command: { type: "string", default: "", description: "Terminal command" },
  },
});
