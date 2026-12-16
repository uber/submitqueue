"use client";

import { AppBrand, AppHeader, AppearanceControl, Timestamp, TimeZoneProvider } from "@submitqueue/web-platform";
import { styled } from "baseui";
import { Block } from "baseui/block";
import { Button } from "baseui/button";
import { useState } from "react";
import { HeadingLarge, HeadingMedium, HeadingSmall, ParagraphSmall } from "baseui/typography";
import { RefreshControls } from "./refresh.js";
import type { ProjectStatusModel, StovepipePageModel } from "../entity/index.js";
import { projectPageFields } from "../core/request-sections.js";
import { Link, Section } from "./components.js";
import { RequestDetails, History } from "./pages.js";
import { QueueRequests } from "./queue.js";
import { OpenIssues, RequestIssues, IssueHistory } from "./issues.js";
import { ProjectResults, RecordedResult } from "./projects.js";
import { ProjectHistory } from "./project-history.js";
import { TrackedProjects } from "./tracked-projects.js";
import { BrokenProjects } from "./broken-projects.js";
import { FixAttempts } from "./fix-attempts.js";
import { ViewSection, viewSectionHref, useViewLinks, useViewSearch, useViewSection } from "./view-sections.js";
import { StovepipeLogo } from "./stovepipe-logo.js";

const ViewLink = styled<typeof Link, { $active: boolean }>(Link, ({ $theme, $active }) => ({
  display: "inline-block",
  paddingTop: $theme.sizing.scale400,
  paddingBottom: $theme.sizing.scale400,
  textDecoration: "none",
  borderBottom: `2px solid ${$active ? $theme.colors.contentPrimary : "transparent"}`,
}));

const ViewNavigation = styled("nav", ({ $theme }) => ({
  display: "flex",
  flexWrap: "wrap",
  columnGap: $theme.sizing.scale700,
  borderBottom: `1px solid ${$theme.colors.borderOpaque}`,
}));

const requestViewTabs = [
  { id: "projects", label: "Project Results" },
  { id: "history", label: "History" },
  { id: "issues", label: "Build and Test Issues" },
  { id: "fix-attempts", label: "Fix Attempts" },
] as const;

const queueViewTabs = [
  { id: "queue", view: "", label: "Requests" },
  { id: "issues", view: "issues", label: "Open issues" },
  { id: "broken-projects", view: "broken-projects", label: "Broken projects" },
  { id: "projects", view: "projects", label: "All projects" },
  { id: "queue-project-history", view: "project-history", label: "Project history" },
  { id: "queue-issue-history", view: "issue-history", label: "Issue history" },
] as const;

type QueueView = typeof queueViewTabs[number]["id"];

const pageDescriptions = {
  projects: "Latest recorded state of every tracked project in the queue.",
  queue: "Requests ordered by acceptance time, newest first.",
  issues: "Open issues grouped by task.",
  "broken-projects": "Tracked broken projects across the queue.",
  "project-history": "Retained observations for one project across requests.",
  "queue-project-history": "Retained observations across all projects in the queue.",
  "issue-history": "Retained events for one issue across requests.",
  "queue-issue-history": "Retained issue events across the queue.",
};

function requestViews(routeKey: string, currentSearch: URLSearchParams | null) {
  const [path, ...query] = routeKey.split("?");
  const search = new URLSearchParams(query.join("?"));
  const selected = requestViewTabs.find(tab => tab.id === (currentSearch ?? search).get("view"))?.id ?? "projects";
  search.delete("view");
  return requestViewTabs.map(tab => {
    const params = new URLSearchParams(search);
    if (tab.id !== "projects") params.set("view", tab.id);
    return { ...tab, selected: tab.id === selected, href: path + (params.size ? `?${params}` : "") };
  });
}

function RequestIssuesView({ model, active }: { model: Extract<StovepipePageModel, { kind: "request" }>; active: boolean }) {
  const search = useViewSearch();
  const initialHref = viewSectionHref(model.key, new URLSearchParams(model.key.split("?")[1]), ["issues"]);
  const href = search ? viewSectionHref(model.key, search, ["issues"]) : null;
  const section = useViewSection("request-issues", href,
    !href || href === initialHref ? model.requestIssues : null, active);
  if (!section.result && !active) return null;
  return <ViewSection cacheKey={href ?? initialHref} {...section} loading="Loading request issues…">
    {issues => issues && <RequestIssues model={issues} projects={!href || href === initialHref ? model.issueProjects : null}
      routeKey={model.key} active={active} />}
  </ViewSection>;
}

function QueueViewContent({ model, activeView }: {
  model: Extract<StovepipePageModel, { kind: QueueView }>;
  activeView: QueueView;
}) {
  const search = useViewSearch();
  const initialHref = viewSectionHref(model.queueHref, new URLSearchParams(model.key.split("?")[1]), ["page"]);
  const href = search ? viewSectionHref(model.queueHref, search, ["page"]) : initialHref;
  const requests = useViewSection("queue-requests", href,
    model.kind === "queue" && href === initialHref ? model.requests : null, activeView === "queue");
  const issues = useViewSection("open-issues", href,
    model.kind === "issues" && href === initialHref ? model.issues : null, activeView === "issues");
  const projects = useViewSection("projects", href,
    model.kind === "projects" && href === initialHref ? model.projects : null, activeView === "projects");
  const brokenProjects = useViewSection("broken-projects", href,
    model.kind === "broken-projects" && href === initialHref ? model.brokenProjects : null, activeView === "broken-projects");
  const projectHistory = useViewSection("project-history", href,
    model.kind === "queue-project-history" && href === initialHref ? model.projectHistory : null, activeView === "queue-project-history");
  const issueHistory = useViewSection("issue-history", href,
    model.kind === "queue-issue-history" && href === initialHref ? model.issueHistory : null, activeView === "queue-issue-history");
  return <>
    <div hidden={activeView !== "queue"}>
      {(requests.result || activeView === "queue") && <ViewSection cacheKey={href} {...requests} loading="Loading requests…">
        {data => data && <QueueRequests initial={data} routeKey={href} />}
      </ViewSection>}
    </div>
    <div hidden={activeView !== "issues"}>
      {(issues.result || activeView === "issues") && <Block marginTop="scale600">
        <ViewSection cacheKey={model.queueHref} {...issues} loading="Loading open issues…">
          {data => data && <OpenIssues initial={data} />}
        </ViewSection>
      </Block>}
    </div>
    <div hidden={activeView !== "projects"}>
      {(projects.result || activeView === "projects") && <Block marginTop="scale600">
        <ViewSection cacheKey={href} {...projects} loading="Loading tracked projects…">
          {data => data && <TrackedProjects model={data} />}
        </ViewSection>
      </Block>}
    </div>
    <div hidden={activeView !== "broken-projects"}>
      {(brokenProjects.result || activeView === "broken-projects") && <Block marginTop="scale600">
        <ViewSection cacheKey={href} {...brokenProjects} loading="Loading broken projects…">
          {data => data && <BrokenProjects model={data} />}
        </ViewSection>
      </Block>}
    </div>
    <div hidden={activeView !== "queue-project-history"}>
      {(projectHistory.result || activeView === "queue-project-history") && <Block marginTop="scale600">
        <ViewSection cacheKey={href} {...projectHistory} loading="Loading project history…">
          {data => data && <ProjectHistory model={data} />}
        </ViewSection>
      </Block>}
    </div>
    <div hidden={activeView !== "queue-issue-history"}>
      {(issueHistory.result || activeView === "queue-issue-history") && <Block marginTop="scale600">
        <ViewSection cacheKey={href} {...issueHistory} loading="Loading issue history…">
          {data => data && <IssueHistory model={data} />}
        </ViewSection>
      </Block>}
    </div>
  </>;
}

function RequestContent({ model }: { model: Extract<StovepipePageModel, { kind: "request" }> }) {
  const search = useViewSearch();
  const { inlineLink } = useViewLinks();
  const tabs = requestViews(model.key, search);
  const initialHref = viewSectionHref(model.key, new URLSearchParams(model.key.split("?")[1]), projectPageFields);
  const href = search ? viewSectionHref(model.key, search, projectPageFields) : initialHref;
  const page = useViewSection("project-results", href, href === initialHref ? model.projectStatus : null);
  const [lastPage, setLastPage] = useState<{ href: string; result: { ok: true; data: ProjectStatusModel } } | null>(null);
  if (page.result?.ok && (lastPage?.result !== page.result || lastPage.href !== href)) {
    setLastPage({ href, result: page.result });
  }
  // Keep the current table and pager mounted until the next page arrives. A failed read for a
  // different cursor is not a result for that cursor, and must not display the old rows.
  const loading = page.result === null;
  const visibleHref = loading ? lastPage?.href ?? href : href;
  return <Section result={model.history}>{history => (
    <Section cacheKey={visibleHref} result={page.result ?? lastPage?.result ?? null}>{projects => {
      const repositoryResult = projects ?? lastPage?.result.data;
      return <Block className="sq-stovepipe-request-content" display="flex" flexDirection="column" gridGap="scale400">
        <section aria-label="Request status">
          <RequestDetails request={history?.request ?? null} repositoryResult={repositoryResult && <RecordedResult degree={repositoryResult.repositoryBreakageDegree} />} />
        </section>
        <ViewNavigation aria-label="Request views">
          {tabs.map(tab => (
            <ViewLink key={tab.id} $active={tab.selected} {...inlineLink(tab.href, ["view"])} scroll={false} aria-current={tab.selected ? "page" : undefined}>{tab.label}</ViewLink>
          ))}
        </ViewNavigation>
        {tabs.map(tab => (
          <section key={tab.id} className="sq-stovepipe-request-view" aria-label={tab.label} hidden={!tab.selected}>
            {(tab.id !== "projects" || !projects) && <HeadingSmall as="h2" marginTop="0" marginBottom="scale400">{tab.label}</HeadingSmall>}
            {tab.id === "projects" ? <>
              {projects ? <ProjectResults model={projects} projectAnalysisDecision={history?.request.projectAnalysisDecision} pageKey={visibleHref} issues={href === initialHref ? model.projectIssues : null}
                active={tab.selected} loadingPage={loading} />
                : loading && <ParagraphSmall role="status">Loading project results…</ParagraphSmall>}
              {page.retry && <Button size="compact" onClick={page.retry}>Retry project results</Button>}
            </> : tab.id === "issues" ? <RequestIssuesView model={model} active={tab.selected} />
              : tab.id === "history" ? history && <History events={history.events} />
                : <FixAttempts routeKey={model.key} initial={model.fixAttempts} active={tab.selected} />}
          </section>
        ))}
      </Block>;
    }}</Section>
  )}</Section>;
}

function Page({ model }: { model: StovepipePageModel }) {
  const search = useViewSearch();
  const queueView = queueViewTabs.some(tab => tab.id === model.kind);
  const selectedView = search ? search.get("view") : model.kind;
  const selectedTab = queueViewTabs.find(tab => tab.view === selectedView || tab.id === selectedView) ?? queueViewTabs[0];
  const queueKind = selectedTab.id;
  const showLatestLink = queueView && (search ? Boolean(search.get("page")) : model.showLatestLink);
  const latestHref = model.queueHref + (selectedTab.view ? `?view=${selectedTab.view}` : "");
  const { inlineLink } = useViewLinks();
  return (
    <Block className={model.kind === "request" ? "sq-app sq-stovepipe-request" : "sq-app"} backgroundColor="backgroundPrimary" color="contentPrimary" font="ParagraphSmall"
      minHeight="100vh" height={model.kind === "request" ? "100dvh" : "auto"} display="grid" gridTemplateColumns="minmax(0, 1fr)" gridTemplateRows={model.kind === "request" ? "auto minmax(min-content, 1fr) auto" : "auto 1fr auto"}
      paddingLeft="scale600" paddingRight="scale600">
      <AppHeader>
        <AppBrand href={model.queueHref} homeLabel="Stovepipe queue" mark={<StovepipeLogo />}>Stovepipe</AppBrand>
        <Block display="flex" alignItems="center" flexWrap gridGap="scale600">
          <AppearanceControl />
          <RefreshControls {...(queueKind !== "queue" && showLatestLink ? { href: latestHref } : {})} />
        </Block>
      </AppHeader>
      <Block as="main" paddingTop="scale400" paddingBottom={model.kind === "request" ? "scale200" : "scale600"}>
        <Block as="nav" aria-label="Queues" display="flex" alignItems="center" flexWrap gridGap="scale500" marginBottom="scale400">
          {model.queues.map((queue) => (
            <Link
              key={queue.name}
              href={queueView ? `${queue.href.split("?")[0]}${queueKind === "queue" ? "" : `?view=${selectedTab.view}`}` : queue.href}
              aria-current={queue.name === model.queue ? "page" : undefined}
            >
              {queue.name}
            </Link>
          ))}
        </Block>
        <Block display="flex" justifyContent="space-between" alignItems="flex-start" flexWrap gridGap="scale400" marginBottom="scale400">
          <div>
            {model.kind === "request" && (
              <ParagraphSmall marginTop="0" marginBottom="scale300">
                <Link href={model.queueHref}>← Queue requests</Link> / {model.queue}
              </ParagraphSmall>
            )}
            {model.kind !== "request" ? <>
              <HeadingLarge marginTop="0" marginBottom="scale300" as="h1">{model.queue}</HeadingLarge>
              <ParagraphSmall marginTop="0">{pageDescriptions[model.kind === "issue-history" || model.kind === "project-history" ? model.kind : queueKind]}</ParagraphSmall>
            </> : <HeadingMedium marginTop="0" marginBottom="0" as="h1">Request {model.requestId}</HeadingMedium>}
          </div>
        </Block>
        {queueView && <ViewNavigation aria-label="Queue views">
          {queueViewTabs.map(tab => <ViewLink key={tab.id} $active={queueKind === tab.id}
            {...inlineLink(model.queueHref + (tab.view ? `?view=${tab.view}` : ""), ["view", "page", "task", "unit"])}
            aria-current={queueKind === tab.id ? "page" : undefined}>{tab.label}</ViewLink>)}
        </ViewNavigation>}
        {showLatestLink && (
          <ParagraphSmall>
            <Link {...inlineLink(latestHref, ["page"])}>{queueKind === "queue" ? "Latest page" : "First page"}</Link>
          </ParagraphSmall>
        )}
        {model.kind === "request" ? <RequestContent model={model} /> : model.kind === "issue-history" ? (
          <Block marginTop="scale600">
            <Section cacheKey={model.key} result={model.issueHistory}>
              {data => data && <IssueHistory model={data} />}
            </Section>
          </Block>
        ) : model.kind === "project-history" ? (
          <Block marginTop="scale600">
            <Section cacheKey={model.key} result={model.projectHistory}>
              {data => data && <ProjectHistory model={data} />}
            </Section>
          </Block>
        ) : <QueueViewContent model={model} activeView={queueKind} />}
      </Block>
      <Block as="footer" paddingTop={model.kind === "request" ? "0" : "scale300"} paddingBottom={model.kind === "request" ? "scale200" : "scale300"} font="ParagraphXSmall" color="contentSecondary">
        Loaded <Timestamp value={model.loadedAtMs} />
      </Block>
    </Block>
  );
}
export function StovepipeApp({ model }: { model: StovepipePageModel }) {
  const pageKey = model.kind === "issue-history" || model.kind === "project-history" ? model.key : model.key.split("?")[0];
  return <TimeZoneProvider><Page key={pageKey} model={model} /></TimeZoneProvider>;
}
