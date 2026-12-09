import type React from "react";
import { Easing, interpolate, useCurrentFrame, useVideoConfig } from "remotion";
import { MONO_FONT, SANS_FONT } from "../fonts";
import { Backdrop } from "./Backdrop";

export type FeatureCardItem = {
  readonly tag: string;
  readonly title: string;
  readonly body: string;
  readonly tone?: "accent" | "ok" | "warn";
};

const TONE_HEX: Record<NonNullable<FeatureCardItem["tone"]>, string> = {
  accent: "#66aecb",
  ok: "#5fae7f",
  warn: "#c9a04a",
};

const FeatureCard: React.FC<{
  readonly item: FeatureCardItem;
  readonly delayFrames: number;
  readonly scaleRatio: number;
}> = ({ item, delayFrames, scaleRatio: s }) => {
  const frame = useCurrentFrame();
  const color = TONE_HEX[item.tone ?? "accent"];

  const opacity = interpolate(frame, [delayFrames, delayFrames + 16], [0, 1], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });
  const slideY = interpolate(frame, [delayFrames, delayFrames + 18], [22, 0], {
    extrapolateLeft: "clamp",
    extrapolateRight: "clamp",
    easing: Easing.bezier(0.16, 1, 0.3, 1),
  });

  return (
    <div
      style={{
        flex: 1,
        backgroundColor: "rgba(22, 29, 32, 0.92)",
        border: "1px solid rgba(102, 174, 203, 0.22)",
        borderTop: `${Math.round(4 * s)}px solid ${color}`,
        borderRadius: Math.round(10 * s),
        padding: `${Math.round(32 * s)}px ${Math.round(30 * s)}px`,
        boxShadow: "0 20px 50px rgba(0, 0, 0, 0.38)",
        display: "flex",
        flexDirection: "column",
        gap: Math.round(14 * s),
        opacity,
        translate: `0px ${slideY}px`,
      }}
    >
      <div
        style={{
          fontFamily: MONO_FONT,
          fontSize: Math.round(17 * s),
          fontWeight: 600,
          letterSpacing: "0.12em",
          textTransform: "uppercase",
          color,
        }}
      >
        {item.tag}
      </div>
      <div
        style={{
          fontFamily: SANS_FONT,
          fontSize: Math.round(34 * s),
          fontWeight: 700,
          color: "#eef3f6",
          lineHeight: 1.18,
          letterSpacing: "-0.02em",
        }}
      >
        {item.title}
      </div>
      <div
        style={{
          fontFamily: SANS_FONT,
          fontSize: Math.round(23 * s),
          fontWeight: 400,
          color: "#b7bfc3",
          lineHeight: 1.42,
        }}
      >
        {item.body}
      </div>
    </div>
  );
};

export const FeatureCardsSlate: React.FC<{
  readonly kicker: string;
  readonly headline: string;
  readonly subtitle: string;
  readonly cards: readonly FeatureCardItem[];
  readonly cardDelays?: readonly number[];
}> = ({ kicker, headline, subtitle, cards, cardDelays }) => {
  const frame = useCurrentFrame();
  const { width } = useVideoConfig();
  const s = width / 1920;

  const headerOpacity = interpolate(frame, [0, 14], [0, 1], {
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
          padding: `${Math.round(88 * s)}px ${Math.round(96 * s)}px`,
          display: "flex",
          flexDirection: "column",
          justifyContent: "center",
          gap: Math.round(48 * s),
        }}
      >
        <div
          style={{
            display: "flex",
            flexDirection: "column",
            gap: Math.round(14 * s),
            opacity: headerOpacity,
          }}
        >
          <div
            style={{
              display: "flex",
              alignItems: "center",
              gap: Math.round(12 * s),
            }}
          >
            <div
              style={{
                width: Math.round(14 * s),
                height: Math.round(14 * s),
                borderRadius: "50%",
                backgroundColor: "#66aecb",
              }}
            />
            <span
              style={{
                fontFamily: MONO_FONT,
                fontSize: Math.round(20 * s),
                fontWeight: 600,
                letterSpacing: "0.14em",
                textTransform: "uppercase",
                color: "#66aecb",
              }}
            >
              {kicker}
            </span>
          </div>
          <h2
            style={{
              margin: 0,
              fontFamily: SANS_FONT,
              fontSize: Math.round(64 * s),
              fontWeight: 800,
              color: "#eef3f6",
              letterSpacing: "-0.025em",
              lineHeight: 1.08,
            }}
          >
            {headline}
          </h2>
          <p
            style={{
              margin: 0,
              fontFamily: SANS_FONT,
              fontSize: Math.round(30 * s),
              color: "#95a1a6",
              maxWidth: Math.round(1380 * s),
              lineHeight: 1.35,
            }}
          >
            {subtitle}
          </p>
        </div>

        <div
          style={{
            display: "flex",
            gap: Math.round(28 * s),
            alignItems: "stretch",
          }}
        >
          {cards.map((card, idx) => (
            <FeatureCard
              key={card.tag}
              item={card}
              delayFrames={cardDelays?.[idx] ?? 12 + idx * 14}
              scaleRatio={s}
            />
          ))}
        </div>
      </div>
    </Backdrop>
  );
};
