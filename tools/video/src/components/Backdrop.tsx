import type React from "react";
import { AbsoluteFill } from "remotion";

export const Backdrop: React.FC<{
  readonly mode?: "dark" | "light";
  readonly children?: React.ReactNode;
}> = ({ mode = "dark", children }) => {
  const isDark = mode === "dark";
  return (
    <AbsoluteFill
      style={{
        backgroundColor: isDark ? "#0d1316" : "#e7eef2",
        backgroundImage: isDark
          ? "radial-gradient(circle at 18% 12%, rgba(29, 106, 138, 0.28) 0%, transparent 46%), radial-gradient(circle at 86% 88%, rgba(47, 125, 79, 0.16) 0%, transparent 42%), linear-gradient(rgba(102, 174, 203, 0.05) 1px, transparent 1px), linear-gradient(90deg, rgba(102, 174, 203, 0.05) 1px, transparent 1px)"
          : "radial-gradient(circle at 15% 10%, rgba(29, 106, 138, 0.12) 0%, transparent 45%), linear-gradient(rgba(29, 106, 138, 0.05) 1px, transparent 1px), linear-gradient(90deg, rgba(29, 106, 138, 0.05) 1px, transparent 1px)",
        backgroundSize: "100% 100%, 100% 100%, 48px 48px, 48px 48px",
        overflow: "hidden",
      }}
    >
      {children}
    </AbsoluteFill>
  );
};
