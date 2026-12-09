"use client";

import { createContext, useContext, useEffect, useState, type MouseEvent, type ReactNode } from "react";
import { Button } from "baseui/button";
import { ParagraphSmall } from "baseui/typography";
import type { RequestSections } from "../core/request-sections.js";
import type { IssueHistoryModel, ProjectsModel, BrokenProjectsModel, ProjectHistoryModel, OpenIssuesModel, QueueRequestsModel, ReadResult } from "../entity/index.js";
import { Section } from "./components.js";

interface ViewSections extends RequestSections {
  "queue-requests": QueueRequestsModel;
  "open-issues": OpenIssuesModel;
  "projects": ProjectsModel;
  "broken-projects": BrokenProjectsModel;
  "project-history": ProjectHistoryModel;
  "issue-history": IssueHistoryModel;
}

export type ViewSectionLoader = <K extends keyof ViewSections>(section: K, href: string, signal: AbortSignal) => Promise<ViewSections[K]>;

interface StovepipeViewNavigation {
  search: string;
  push(href: string): void;
  loadSection: ViewSectionLoader;
}

const StovepipeViewContext = createContext<StovepipeViewNavigation | null>(null);

export function StovepipeViewProvider({ value, children }: { value: StovepipeViewNavigation; children: ReactNode }) {
  return <StovepipeViewContext.Provider value={value}>{children}</StovepipeViewContext.Provider>;
}

export function useViewSearch() {
  const navigation = useContext(StovepipeViewContext);
  return navigation ? new URLSearchParams(navigation.search) : null;
}

export function viewSectionHref(href: string, search: URLSearchParams, fields: readonly string[]) {
  const path = href.split("?")[0];
  const params = new URLSearchParams();
  for (const key of fields) {
    const value = search.get(key);
    if (value) params.set(key, value);
  }
  return path + (params.size ? `?${params}` : "");
}

export function useViewLinks() {
  const navigation = useContext(StovepipeViewContext);
  function viewHref(href: string, fields: readonly string[]) {
    if (!navigation) return href;
    const [path, query] = href.split("?");
    const target = new URLSearchParams(query);
    const search = new URLSearchParams(navigation.search);
    for (const key of fields) {
      const value = target.get(key);
      if (value) search.set(key, value);
      else search.delete(key);
    }
    return path + (search.size ? `?${search}` : "");
  }
  return {
    inlineLink(href: string, fields: readonly string[]) {
      if (!navigation) return { href };
      const next = viewHref(href, fields);
      return {
        href: next,
        onClick: (event: MouseEvent<HTMLAnchorElement>) => {
          if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
          event.preventDefault();
          navigation.push(next);
        },
      };
    },
    pushView: navigation ? (href: string, fields: readonly string[]) => navigation.push(viewHref(href, fields)) : null,
  };
}

export function useViewSection<K extends keyof ViewSections>(section: K, href: string | null, initial: ReadResult<ViewSections[K]> | null | undefined, active = true) {
  const loadSection = useContext(StovepipeViewContext)?.loadSection;
  const [loaded, setLoaded] = useState<{ href: string; result: ReadResult<ViewSections[K]> } | null>(null);
  const [retry, setRetry] = useState<{ href: string; initial: typeof initial } | null>(null);
  // An explicit retry supersedes a failed server snapshot, but a newer snapshot wins.
  const result = (retry?.href === href && retry.initial === initial ? null : initial) ?? (loaded?.href === href ? loaded?.result : null);

  useEffect(() => {
    if (!active || !href || !loadSection || result) return;
    const controller = new AbortController();
    void loadSection(section, href, controller.signal).then(
      data => { if (!controller.signal.aborted) setLoaded({ href, result: { ok: true, data } }); },
      () => { if (!controller.signal.aborted) setLoaded({ href, result: { ok: false, error: "Could not load these results." } }); },
    );
    return () => controller.abort();
  }, [section, href, active, loadSection, result, retry]);

  return {
    result,
    retry: loadSection && href && result && !result.ok ? () => {
      setLoaded(null);
      setRetry({ href, initial });
    } : undefined,
  };
}

export function ViewSection<T>({ result, retry, cacheKey, loading, children }: {
  result: ReadResult<T> | null | undefined;
  retry: (() => void) | undefined;
  cacheKey: string;
  loading: string;
  children(data: T | null): ReactNode;
}) {
  if (!result) return <ParagraphSmall role="status">{loading}</ParagraphSmall>;
  return <>
    <Section result={result} cacheKey={cacheKey}>{children}</Section>
    {retry && <Button size="compact" onClick={retry}>Retry</Button>}
  </>;
}
