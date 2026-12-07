"use client";

import { createContext, useContext, useMemo, useRef, useState, type ReactNode } from "react";
import type { WebPageModel } from "../entity/index.js";
import { useWebNavigation, type WebLinkProps } from "@submitqueue/web-platform";
import { styled } from "baseui";
import { StyledLink } from "baseui/link";

/** Client-side controls of the enclosing {@link WebApp}. */
export interface WebAppControls {
  /** Moves to an in-app href. */
  navigate(href: string): Promise<void>;
  /** Refreshes the current page; rejects when the refresh fails. */
  refresh(): Promise<void>;
  /** Whether the host refreshes without a document reload, so polling is worthwhile. */
  readonly automaticRefresh: boolean;
  /** Source-review authorities selected by the host for the current page. */
  readonly githubReviewHosts: readonly string[];
  /** Whether a manual or automatic page refresh is already in flight. */
  readonly refreshing: boolean;
}

const AppContext = createContext<WebAppControls | null>(null);

export function useWebApp(): WebAppControls | null {
  return useContext(AppContext);
}

export interface WebAppProps {
  model: WebPageModel;
  children: ReactNode;
}

/**
 * Renders the host's current page model and gives its components navigation
 * and refresh through the host's `WebNavigationProvider`. The host owns the
 * model: a refresh or navigation re-renders `WebApp` with a new one.
 */
export function WebApp({ model, children }: WebAppProps) {
  const navigation = useWebNavigation();
  const modelRef = useRef(model);
  const pageRefreshInFlight = useRef<Promise<void> | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  modelRef.current = model;

  const controls = useMemo<WebAppControls>(() => ({
    automaticRefresh: navigation.refresh !== undefined,
    get githubReviewHosts() { return modelRef.current.githubReviewHosts ?? []; },
    refreshing,
    async navigate(href) {
      if (navigation.push) {
        navigation.push(href);
      } else {
        window.location.assign(href);
      }
    },
    async refresh() {
      if (pageRefreshInFlight.current) return pageRefreshInFlight.current;
      if (!navigator.onLine || document.visibilityState === "hidden") return;
      const refreshCurrentPage = async () => {
        const refreshHref = modelRef.current.refresh.refreshHref;
        if (navigation.refresh) {
          await navigation.refresh(refreshHref);
        } else {
          window.location.assign(refreshHref ?? `${window.location.pathname}${window.location.search}`);
        }
      };
      setRefreshing(true);
      pageRefreshInFlight.current = refreshCurrentPage();
      try {
        await pageRefreshInFlight.current;
      } finally {
        pageRefreshInFlight.current = null;
        setRefreshing(false);
      }
    },
  }), [navigation, refreshing]);

  return <AppContext.Provider value={controls}>{children}</AppContext.Provider>;
}

/** BaseUI link foreground remains readable on primary and secondary surfaces. */
export const AccentLink = styled(StyledLink, ({ $theme }) => ({
  color: $theme.colors.linkText,
  textDecoration: "underline",
  ":visited": { color: $theme.colors.linkText },
  ":hover": { color: $theme.colors.linkText, textDecoration: "underline" },
}));

/** An underlined in-app link using the host's router when supplied. */
export function WebLink({ className = "", ...props }: WebLinkProps) {
  const { Link } = useWebNavigation();
  return <AccentLink $as={Link ?? "a"} className={className} {...props} />;
}
