import type React from "react";
import { useEffect, useState } from "react";
import { useDelayRender } from "remotion";
import { ensureFontsLoaded } from "../fonts";

export const FontGate: React.FC<{ readonly children: React.ReactNode }> = ({
  children,
}) => {
  const { delayRender, continueRender, cancelRender } = useDelayRender();
  const [handle] = useState(() => delayRender("Loading cardiscope fonts"));

  useEffect(() => {
    ensureFontsLoaded()
      .then(() => continueRender(handle))
      .catch((err) => cancelRender(err));
  }, [handle, continueRender, cancelRender]);

  return <>{children}</>;
};
