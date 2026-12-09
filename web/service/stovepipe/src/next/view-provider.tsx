"use client";

import { useSearchParams } from "next/navigation";
import type { ReactNode } from "react";
import { OpenIssuePagesProvider, RequestPagesProvider, StovepipeViewProvider, type OpenIssuePageLoader, type RequestPageLoader, type ViewSectionLoader } from "@submitqueue/web-stovepipe";

const loadSection: ViewSectionLoader = async (section, href, signal) => {
  const target = new URL(href, window.location.origin);
  const search = target.searchParams;
  search.set("path", target.pathname);
  const queueView = section === "queue-requests" || section === "open-issues" || section === "projects" || section === "broken-projects" || section === "project-history" || section === "issue-history";
  if (!queueView) search.set("section", section);
  const response = await fetch(`/api/${queueView ? section : "request-section"}?${search}`, { signal, cache: "no-store" });
  if (!response.ok) throw new Error("View section unavailable");
  return response.json();
};

const loadRequestPage: RequestPageLoader = (href, signal) => loadSection("queue-requests", href, signal);
const loadOpenIssuePage: OpenIssuePageLoader = (href, signal) => loadSection("open-issues", href, signal);

// Next tracks native history changes without requesting a new server page.
function push(href: string) {
  if (href !== window.location.pathname + window.location.search)
    window.history.pushState(null, "", href);
}

export function NextStovepipeViewProvider({ children }: { children: ReactNode }) {
  const search = useSearchParams().toString();
  return <StovepipeViewProvider value={{ search, push, loadSection }}>
    <RequestPagesProvider loadPage={loadRequestPage}>
      <OpenIssuePagesProvider loadPage={loadOpenIssuePage}>{children}</OpenIssuePagesProvider>
    </RequestPagesProvider>
  </StovepipeViewProvider>;
}
