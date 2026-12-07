"use client";

import type { WebRefreshModel } from "../entity/index.js";
import { AutoRefresh } from "@submitqueue/web-platform";
import { useWebApp } from "./web-app.js";
import { useRef, useState } from "react";
import { Block } from "baseui/block";
import { Button, KIND, SIZE } from "baseui/button";

/** Manual refresh and opt-in polling through the enclosing host's navigation. */
export function WebRefreshControl({ refresh }: { refresh: WebRefreshModel }) {
  const app = useWebApp();
  const currentRefresh = useRef(refresh);
  currentRefresh.current = refresh;
  const [message, setMessage] = useState<{ refresh: WebRefreshModel; text: string } | null>(null);
  if (!app) {
    return null;
  }
  const announceRefreshResult = (text: string) => setMessage({ refresh: currentRefresh.current, text });
  const refreshPageOnce = async () => {
    if (app.refreshing || currentRefresh.current.manualRefreshAllowed === false) return;
    if (!navigator.onLine || document.visibilityState === "hidden") {
      announceRefreshResult("Refresh paused. Go online and return to this page to retry.");
      return;
    }
    const href = window.location.href;
    announceRefreshResult("Refreshing…");
    try {
      await app.refresh();
      if (window.location.href === href) announceRefreshResult(currentRefresh.current.readFailed ? "Refresh finished; some data is still unavailable." : "Refresh complete.");
    } catch {
      if (window.location.href === href) announceRefreshResult("Refresh failed. Try again.");
    }
  };
  return <Block display="flex" alignItems="center" flexWrap gridGap="scale300">
    <Button kind={KIND.tertiary} size={SIZE.compact} aria-label="Refresh page now"
      aria-busy={app.refreshing} aria-disabled={app.refreshing || refresh.manualRefreshAllowed === false}
      onClick={() => void refreshPageOnce()}>{app.refreshing ? "Refreshing…" : refresh.readFailed && refresh.transientFailureCount > 0 ? "Retry" : "Refresh"}</Button>
    <AutoRefresh terminal={refresh.terminal} transientFailureCount={refresh.transientFailureCount}
      available={app.automaticRefresh} refresh={app.refresh} />
    {message?.refresh === refresh ? <Block as="span" role="status" font="ParagraphXSmall" color="contentSecondary" maxWidth="260px">{message.text}</Block> : null}
  </Block>;
}
