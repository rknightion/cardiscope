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
import { MONO_FONT, SANS_FONT } from "../fonts";
import { Backdrop } from "./Backdrop";
import { FactPopup } from "./FactPopup";
import { HeadlineOverlay } from "./HeadlineOverlay";

export const ThemeWipeScene: React.FC<{
  readonly eyebrow?: string;
  readonly headline?: string;
  readonly detail?: string;
  readonly badge?: string;
  readonly fullscreen?: boolean;
}> = ({
  eyebrow = "LIGHT & DARK",
  headline = "Single static Go binary · Zero runtime dependencies",
  detail = "",
  badge = "m7kni.io/cardiscope",
  fullscreen = false,
}) => {
  const frame = useCurrentFrame();
  const { width, height, durationInFrames } = useVideoConfig();

  const wipePct = interpolate(
    frame,
    [16, Math.max(36, durationInFrames - 28)],
    [0, 100],
    {
      extrapolateLeft: "clamp",
      extrapolateRight: "clamp",
      easing: Easing.bezier(0.65, 0, 0.35, 1),
    },
  );

  if (fullscreen) {
    const s = width / 1280;
    return (
      <AbsoluteFill style={{ backgroundColor: "#101618", overflow: "hidden" }}>
        <Img
          src={staticFile("captures/overview-after.png")}
          style={{
            position: "absolute",
            inset: 0,
            width: "100%",
            height: "100%",
            objectFit: "cover",
          }}
        />
        <div
          style={{
            position: "absolute",
            inset: 0,
            clipPath: `inset(0 ${100 - wipePct}% 0 0)`,
          }}
        >
          <Img
            src={staticFile("captures/overview-dark.png")}
            style={{
              width: "100%",
              height: "100%",
              objectFit: "cover",
            }}
          />
        </div>
        <div
          style={{
            position: "absolute",
            top: 0,
            bottom: 0,
            left: `${wipePct}%`,
            width: Math.max(2, Math.round(3 * s)),
            backgroundColor: "#66aecb",
            boxShadow: "0 0 20px rgba(102, 174, 203, 0.85)",
            opacity: wipePct > 1 && wipePct < 99 ? 1 : 0,
          }}
        />
        <FactPopup
          name="Theme lockup"
          eyebrow={eyebrow}
          title={headline}
          detail={detail}
          metric={badge}
          tone="accent"
          position="bottom-right"
          delayFrames={12}
        />
      </AbsoluteFill>
    );
  }

  const s = width / 1920;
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
        name="Theme headline"
        eyebrow={eyebrow}
        headline={headline}
        badge={badge}
        badgeTone="accent"
      />
      <div
        style={{
          position: "absolute",
          left: (width - frameW) / 2,
          top: topPad + (availH - frameH) / 2,
          width: frameW,
          borderRadius: Math.round(12 * s),
          overflow: "hidden",
          border: "1px solid rgba(102, 174, 203, 0.32)",
          boxShadow: "0 28px 70px rgba(0, 0, 0, 0.5)",
          backgroundColor: "#101618",
        }}
      >
        <div
          style={{
            height: chromeH,
            backgroundColor: "#161d20",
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
            http://127.0.0.1:8080/
          </div>
          <div
            style={{
              marginLeft: "auto",
              color: "#66aecb",
              fontFamily: SANS_FONT,
              fontSize: Math.round(13 * s),
              fontWeight: 600,
            }}
          >
            prefers-color-scheme
          </div>
        </div>
        <div style={{ position: "relative", width: frameW, height: frameH }}>
          <Img
            src={staticFile("captures/overview-after.png")}
            style={{
              position: "absolute",
              inset: 0,
              width: "100%",
              height: "100%",
              objectFit: "cover",
            }}
          />
          <div
            style={{
              position: "absolute",
              inset: 0,
              clipPath: `inset(0 ${100 - wipePct}% 0 0)`,
            }}
          >
            <Img
              src={staticFile("captures/overview-dark.png")}
              style={{
                width: "100%",
                height: "100%",
                objectFit: "cover",
              }}
            />
          </div>
          <div
            style={{
              position: "absolute",
              top: 0,
              bottom: 0,
              left: `${wipePct}%`,
              width: Math.max(2, Math.round(3 * s)),
              backgroundColor: "#66aecb",
              boxShadow: "0 0 18px rgba(102, 174, 203, 0.85)",
              opacity: wipePct > 1 && wipePct < 99 ? 1 : 0,
            }}
          />
        </div>
      </div>
    </Backdrop>
  );
};
