import { useEffect, useRef, useState } from "react";

/** Track whether the page is currently visible. */
export function usePageVisible(): boolean {
  const [visible, setVisible] = useState(() =>
    typeof document === "undefined" ? true : document.visibilityState === "visible",
  );

  useEffect(() => {
    const update = () => setVisible(document.visibilityState === "visible");
    update();
    document.addEventListener("visibilitychange", update);
    return () => document.removeEventListener("visibilitychange", update);
  }, []);

  return visible;
}

/**
 * Run `callback` on an interval only while the page is visible. When the tab
 * becomes visible again it refreshes once immediately and restarts the timer.
 */
export function useVisibleInterval(callback: () => void, delayMs: number): void {
  const callbackRef = useRef(callback);
  useEffect(() => {
    callbackRef.current = callback;
  }, [callback]);

  useEffect(() => {
    let timer: number | undefined;
    const stop = () => {
      if (timer !== undefined) {
        window.clearInterval(timer);
        timer = undefined;
      }
    };
    const schedule = () => {
      stop();
      if (document.visibilityState !== "visible") return;
      timer = window.setInterval(() => {
        if (document.visibilityState === "visible") callbackRef.current();
      }, delayMs);
    };
    const handleVisibility = () => {
      const wasHidden = timer === undefined;
      schedule();
      if (document.visibilityState === "visible" && wasHidden) callbackRef.current();
    };
    schedule();
    document.addEventListener("visibilitychange", handleVisibility);
    return () => {
      stop();
      document.removeEventListener("visibilitychange", handleVisibility);
    };
  }, [delayMs]);
}
