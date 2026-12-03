"use client";

import { useCallback, useSyncExternalStore } from "react";

const TICK_MS = 1_000;

const listeners = new Set<() => void>();
let nowMs = 0;
let timer: ReturnType<typeof setInterval> | null = null;

function tick(): void {
  nowMs = Date.now();
  for (const listener of listeners) listener();
}

function startTicking(): void {
  if (timer === null && document.visibilityState !== "hidden") timer = setInterval(tick, TICK_MS);
}

function stopTicking(): void {
  if (timer !== null) clearInterval(timer);
  timer = null;
}

function onVisibilityChange(): void {
  if (document.visibilityState === "hidden") {
    stopTicking();
    return;
  }
  tick();
  startTicking();
}

function subscribe(listener: () => void): () => void {
  if (listeners.size === 0) {
    nowMs = Date.now();
    document.addEventListener("visibilitychange", onVisibilityChange);
    startTicking();
  }
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) {
      document.removeEventListener("visibilitychange", onVisibilityChange);
      stopTicking();
    }
  };
}

const currentNowMs = (): number => (listeners.size === 0 ? Date.now() : nowMs);

/**
 * The value of `select` at the current time, refreshed every second from one clock shared by all callers,
 * and paused while the document is hidden. Returns null during server rendering and the matching first client render.
 * `select` must return a primitive: a component re-renders only when its selected value changes, so a row showing
 * minutes does not re-render every second.
 */
export function useNow<T extends string | number | boolean>(select: (nowMs: number) => T): T | null {
  const getSnapshot = useCallback(() => select(currentNowMs()), [select]);
  return useSyncExternalStore(subscribe, getSnapshot, () => null);
}
