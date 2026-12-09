"use client";

import type { ReactNode } from "react";
import { RequestCancellationProvider, RequestPagesProvider, type RequestCancellation, type RequestPageLoader } from "@submitqueue/web-submitqueue";

// A queue page `/queue/<queue>?…` reads its requests from `/api/queue/<queue>/requests?…`.
const loadPage: RequestPageLoader = async (href, signal) => {
  const continuation = new URL(href, window.location.origin);
  const response = await fetch(`/api${continuation.pathname}/requests${continuation.search}`, { signal, cache: "no-store" });
  if (!response.ok) throw new Error("Queue page unavailable");
  return response.json();
};

const requestCancellation: RequestCancellation = async input => {
  const response = await fetch("/api/cancel", {
    method: "POST",
    mode: "same-origin",
    credentials: "same-origin",
    headers: { "content-type": "application/json" },
    cache: "no-store",
    body: JSON.stringify({ ...input, confirmed: true }),
  });
  // Non-JSON responses cannot confirm whether the mutation reached the gateway.
  if (!response.headers.get("content-type")?.includes("application/json")) return { kind: "unconfirmed" };
  return response.json();
};

export function QueueProvider({ children }: { children: ReactNode }) {
  return <RequestPagesProvider loadPage={loadPage}><RequestCancellationProvider requestCancellation={requestCancellation}>{children}</RequestCancellationProvider></RequestPagesProvider>;
}
