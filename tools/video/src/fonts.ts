import { loadFont } from "@remotion/fonts";
import { staticFile } from "remotion";

export const SANS_FONT = "Hanken Grotesk";
export const MONO_FONT = "JetBrains Mono";

let loaded = false;

export const ensureFontsLoaded = async () => {
  if (loaded) return;
  loaded = true;
  await Promise.all([
    loadFont({
      family: SANS_FONT,
      url: staticFile("fonts/HankenGrotesk-Variable.woff2"),
      weight: "300 900",
      style: "normal",
      format: "woff2",
    }),
    loadFont({
      family: MONO_FONT,
      url: staticFile("fonts/JetBrainsMono-Regular.woff2"),
      weight: "400",
      style: "normal",
      format: "woff2",
    }),
    loadFont({
      family: MONO_FONT,
      url: staticFile("fonts/JetBrainsMono-SemiBold.woff2"),
      weight: "600",
      style: "normal",
      format: "woff2",
    }),
  ]);
};
