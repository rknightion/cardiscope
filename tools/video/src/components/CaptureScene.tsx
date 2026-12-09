import type React from "react";
import { Backdrop } from "./Backdrop";
import { BrowserStage, type SpotlightRect } from "./BrowserStage";
import { HeadlineOverlay } from "./HeadlineOverlay";

export type CaptureSceneProps = {
  readonly eyebrow: string;
  readonly headline: string;
  readonly badge?: string;
  readonly badgeTone?: "accent" | "ok" | "warn";
  readonly capture: string;
  readonly urlLabel?: string;
  readonly darkChrome?: boolean;
  readonly zoomFrom?: number;
  readonly zoomTo?: number;
  readonly focusOrigin?: string;
  readonly spotlight?: SpotlightRect;
};

export const CaptureScene: React.FC<CaptureSceneProps> = ({
  eyebrow,
  headline,
  badge,
  badgeTone = "accent",
  capture,
  urlLabel,
  darkChrome = false,
  zoomFrom = 1.0,
  zoomTo = 1.03,
  focusOrigin = "50% 40%",
  spotlight,
}) => {
  return (
    <Backdrop mode="dark">
      <HeadlineOverlay
        name="Scene headline"
        eyebrow={eyebrow}
        headline={headline}
        badge={badge}
        badgeTone={badgeTone}
      />
      <BrowserStage
        capture={capture}
        urlLabel={urlLabel}
        darkChrome={darkChrome}
        zoomFrom={zoomFrom}
        zoomTo={zoomTo}
        focusOrigin={focusOrigin}
        spotlight={spotlight}
      />
    </Backdrop>
  );
};
