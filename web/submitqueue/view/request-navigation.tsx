"use client";

import { useEffect, useRef, useState, type MouseEvent, type ReactNode } from "react";
import { WebPaths } from "../core/paths.js";
import { WebLink } from "./web-app.js";

const returnContextKey = "submitqueue.request-return";

interface RequestReturnContext {
  queue: string;
  sqid: string;
  basePath: string;
  statuses: string[];
}

function sameTabClick(event: MouseEvent<HTMLAnchorElement>): boolean {
  return !event.defaultPrevented && event.button === 0 && !event.ctrlKey && !event.metaKey &&
    !event.shiftKey && !event.altKey && (!event.currentTarget.target || event.currentTarget.target === "_self");
}

function saveReturnContext(context: RequestReturnContext | null): void {
  try {
    if (context) {
      window.sessionStorage.setItem(returnContextKey, JSON.stringify(context));
    } else {
      window.sessionStorage.removeItem(returnContextKey);
    }
  } catch {
    // Browser storage can be disabled; navigation still has the canonical queue fallback.
  }
}

export function rememberQueueReturn(queue: string, sqid: string, paths: WebPaths): void {
  saveReturnContext(window.location.pathname === paths.requests(queue) ? {
    queue, sqid, basePath: paths.basePath,
    statuses: [...new Set(new URLSearchParams(window.location.search).getAll("status"))].filter(Boolean).sort(),
  } : null);
}

export function RequestLink({ queue, sqid, basePath = "", children }: {
  queue: string; sqid: string; basePath?: string; children: ReactNode;
}) {
  const paths = new WebPaths({ basePath });
  return <WebLink href={paths.request(queue, sqid)} onClick={event => {
    if (sameTabClick(event)) rememberQueueReturn(queue, sqid, paths);
  }}>{children}</WebLink>;
}

/** Transfers same-tab navigation context once, keeping it out of copied request URLs and reloads. */
export function useRequestReturn(queue: string, sqid: string, paths: WebPaths, fallback: string, view: "summary" | "history") {
  const [context, setContext] = useState<RequestReturnContext | null>(null);
  const initialized = useRef("");
  const identity = JSON.stringify([paths.basePath, queue, sqid, view]);
  useEffect(() => {
    if (initialized.current === identity) return;
    initialized.current = identity;
    let saved: unknown;
    try {
      saved = JSON.parse(window.sessionStorage.getItem(returnContextKey) ?? "null");
      window.sessionStorage.removeItem(returnContextKey);
    } catch {
      saved = null;
    }
    const value = saved as Partial<RequestReturnContext> | null;
    setContext(value?.queue === queue && value.sqid === sqid && value.basePath === paths.basePath &&
      Array.isArray(value.statuses) && value.statuses.every(status => typeof status === "string" && status !== "") ?
      value as RequestReturnContext : null);
  }, [identity, paths.basePath, queue, sqid]);
  const current = context?.queue === queue && context.sqid === sqid && context.basePath === paths.basePath ? context : null;
  return {
    href: current ? paths.requests(queue, { statuses: current.statuses }) : fallback,
    rememberTab(event: MouseEvent<HTMLAnchorElement>) {
      if (sameTabClick(event)) saveReturnContext(current);
    },
  };
}
