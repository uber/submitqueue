"use client";

import { selectOverrides, Timestamp, useWebNavigation } from "@submitqueue/web-platform";
import { Block } from "baseui/block";
import { Select } from "baseui/select";
import { StyledTableBodyCell, StyledTableBodyRow } from "baseui/table-semantic";
import { Tag } from "baseui/tag";
import { StatefulTooltip } from "baseui/tooltip";
import { HeadingSmall, ParagraphSmall } from "baseui/typography";
import { Fragment, useTransition } from "react";
import { ProjectAnalysisDecision, type ProjectStatusModel, type ProjectIssuesSelection } from "../entity/index.js";
import { projectIssueFields, projectPageFields, selectProjectIssues } from "../core/request-sections.js";
import { ViewSection, viewSectionHref, useViewLinks, useViewSearch, useViewSection } from "./view-sections.js";
import { Link, Table } from "./components.js";

export function RecordedResult({ degree }: { degree: number | null }) {
  return (
    <Tag closeable={false} size="small" kind={
      degree === null ? "neutral" : degree === 0 ? "positive" : "negative"
    }>
      {degree === null ? "No result recorded" : degree === 0 ? "Green" : degree === 1 ? "Breakage" : "Partial Breakage"}
    </Tag>
  );
}

function projectRecordingStatus(model: ProjectStatusModel): {
  label: string; explanation: string; kind: "blue" | "neutral";
} {
  if (model.complete) return {
    label: "Recording finished", kind: "neutral",
    explanation: "Project result recording has finished. See the recorded results for the outcome.",
  };
  switch (model.requestState) {
    case "accepted": return {
      label: "Waiting to start", kind: "blue",
      explanation: "This request is waiting to start validation.",
    };
    case "processing": return {
      label: "Waiting for builds", kind: "blue",
      explanation: "Waiting for builds to finish before recording project results.",
    };
    case "succeeded":
    case "failed": return {
      label: "Results pending", kind: "blue",
      explanation: "Validation has ended. Project results are pending; recording may be queued or in progress.",
    };
    case "cancelled": return {
      label: "Cancelled", kind: "neutral",
      explanation: "Validation was cancelled. No project results are expected.",
    };
    case "superseded": return {
      label: "Superseded", kind: "neutral",
      explanation: "A newer request replaced this request. No project results are expected.",
    };
    default: return {
      label: "Status unknown", kind: "neutral",
      explanation: "Project recording status is unavailable for this request state.",
    };
  }
}

function projectAnalysisStatus(decision: ProjectAnalysisDecision): {
  label: string; explanation: string;
} {
  switch (decision) {
    case ProjectAnalysisDecision.ENABLED: return {
      label: "Analysis enabled",
      explanation: "Project analysis was enabled for this request.",
    };
    case ProjectAnalysisDecision.DISABLED: return {
      label: "Analysis disabled",
      explanation: "Project analysis was disabled for this request.",
    };
    default: return {
      label: "Enablement unavailable",
      explanation: "No saved project-analysis decision is available for this request.",
    };
  }
}

const projectPaginationFields = [...projectPageFields, ...projectIssueFields];

export function ProjectResults({ model, pageKey, issues, active = true, loadingPage = false, projectAnalysisDecision = ProjectAnalysisDecision.UNKNOWN }: {
  model: ProjectStatusModel;
  pageKey: string;
  issues?: ProjectIssuesSelection | null;
  active?: boolean;
  loadingPage?: boolean;
  projectAnalysisDecision?: ProjectAnalysisDecision | undefined;
}) {
  const search = useViewSearch();
  const { inlineLink, pushView } = useViewLinks();
  const selection = loadingPage ? null : search ? selectProjectIssues(search) : issues;
  const href = search && selection && model.projects.some(entry => entry.issuesHref && entry.project === selection.project)
    ? viewSectionHref(pageKey, search, [...projectIssueFields, ...projectPageFields]) : null;
  const issuePage = useViewSection("project-issues", href,
    issues?.key === selection?.key ? issues?.result : null, active);
  const navigation = useWebNavigation();
  const [pending, startTransition] = useTransition();
  const recordingStatus = projectRecordingStatus(model);
  const analysisStatus = projectAnalysisStatus(projectAnalysisDecision);
  const repositoryOnlyBreakage = model.complete && model.repositoryBreakageDegree === 1
    && !model.projects.length && !model.firstHref && !model.nextHref;
  const options = model.pageSizeChoices.map(choice => ({
    id: choice.value, label: String(choice.value), href: choice.href,
  }));
  function renderPagination() {
    const id = "project-page-size";
    return <Block as="nav" aria-label="Project pages (bottom)" display="flex" alignItems="center" justifyContent="space-between" flexWrap gridGap="scale400" marginTop="scale300">
      <ParagraphSmall role={loadingPage ? "status" : undefined} margin="0" color="contentSecondary">{loadingPage
        ? "Loading project results…" : `${model.projects.length} projects on this page${model.nextHref ? " · More results available" : " · Last page"}`}</ParagraphSmall>
      <Block display="flex" alignItems="center" flexWrap gridGap="scale500">
        <Block display="flex" alignItems="center" gridGap="scale300">
          <label htmlFor={id}>Projects per page</label>
          <Block width="90px">
            <Select id={id} aria-label="Projects per page" size="compact" clearable={false}
              options={options} value={options.filter(option => option.id === model.pageSize)}
              overrides={selectOverrides} isLoading={pending} disabled={loadingPage || pending}
              onChange={({ value }) => {
                const option = value[0];
                if (!option || option.id === model.pageSize || typeof option.href !== "string") return;
                const href = option.href;
                if (pushView) pushView(href, projectPaginationFields);
                else if (navigation.push) startTransition(() => navigation.push?.(href, { scroll: false }));
                else window.location.assign(href);
              }} />
          </Block>
        </Block>
        {model.firstHref && <Link {...inlineLink(model.firstHref, projectPaginationFields)} scroll={false}>First projects</Link>}
        {model.nextHref && <Link {...inlineLink(model.nextHref, projectPaginationFields)} scroll={false}>Next projects →</Link>}
      </Block>
    </Block>;
  }
  return (
    <>
      <Block display="flex" alignItems="center" flexWrap gridGap="scale400" marginBottom="scale400">
        <HeadingSmall as="h2" margin="0">Project Results</HeadingSmall>
        <StatefulTooltip content={analysisStatus.explanation} accessibilityType="tooltip">
          <span tabIndex={0} aria-label="Project analysis enablement">
            <Tag closeable={false} size="small" noMargin contentMaxWidth={null} kind="neutral">
              {analysisStatus.label}
            </Tag>
          </span>
        </StatefulTooltip>
        {(projectAnalysisDecision !== ProjectAnalysisDecision.DISABLED || model.complete) && <StatefulTooltip content={recordingStatus.explanation} accessibilityType="tooltip">
          <span tabIndex={0} aria-label="Project result recording">
            <Tag closeable={false} size="small" noMargin contentMaxWidth={null} kind={recordingStatus.kind}>
              {recordingStatus.label}
            </Tag>
          </span>
        </StatefulTooltip>}
        <ParagraphSmall margin="0" color="contentSecondary">Results updated: {model.updatedAtMs === "0"
          ? "Unknown" : <Timestamp value={model.updatedAtMs} />}</ParagraphSmall>
      </Block>
      {repositoryOnlyBreakage ? (
        <Block role="region" aria-label="Recorded project results" display="flex" flexDirection="column" alignItems="center" justifyContent="center"
          flex="1 1 0px" minHeight="12rem" padding="scale600" $style={{ textAlign: "center" }}>
          <ParagraphSmall marginTop="0" marginBottom="scale300">Repository-wide breakage recorded</ParagraphSmall>
          <ParagraphSmall margin="0" color="contentSecondary">This request is fully broken at the repository level. No individual project results were recorded.</ParagraphSmall>
        </Block>
      ) : <Table key={pageKey} label="Recorded project results" headers={["Project", "Project type", "Recorded result", "Issues"]} fill>
        {model.projects.map(entry => {
          const selected = Boolean(entry.issuesHref) && selection?.project === entry.project;
          return <Fragment key={entry.project}>
            <StyledTableBodyRow>
              <StyledTableBodyCell><Link href={entry.historyHref}>{entry.project}</Link></StyledTableBodyCell>
              <StyledTableBodyCell>{entry.projectType || "Unknown"}</StyledTableBodyCell>
              <StyledTableBodyCell><RecordedResult degree={entry.breakageDegree} /></StyledTableBodyCell>
              <StyledTableBodyCell>{entry.issuesHref
                ? <Link {...inlineLink(selected ? (search ? pageKey : issues?.closeHref ?? pageKey) : entry.issuesHref, projectIssueFields)} scroll={false} aria-expanded={selected}>{selected ? "Hide issues" : "Show issues"}</Link>
                : entry.breakageDegree === 0 ? "No issues" : "Not available"}</StyledTableBodyCell>
            </StyledTableBodyRow>
            {selected && <StyledTableBodyRow><StyledTableBodyCell colSpan={4}>
              <section aria-label={`Issue attribution for ${entry.project}`}>
              <ViewSection cacheKey={selection?.key ?? ""} {...issuePage} loading="Loading project issues…">{page => page && <>
                {!page.complete ? <ParagraphSmall>Project attribution is not available yet or did not complete.</ParagraphSmall>
                  : page.issues.length ? <Table label={`Issues affecting ${entry.project}`} headers={["Task", "Unit"]}>
                    {page.issues.map(issue => <StyledTableBodyRow key={JSON.stringify([issue.taskId, issue.unitId])}>
                      <StyledTableBodyCell>{issue.taskId}</StyledTableBodyCell>
                      <StyledTableBodyCell><Block as="code" font="MonoParagraphXSmall">{issue.unitId}</Block></StyledTableBodyCell>
                    </StyledTableBodyRow>)}
                  </Table> : <ParagraphSmall>No issues attributed to this project in this request.</ParagraphSmall>}
                <Block as="nav" aria-label="Project issue pages" display="flex" flexWrap gridGap="scale400" marginTop="scale300">
                  {page.firstHref && <Link {...inlineLink(page.firstHref, projectIssueFields)} scroll={false}>First project issues</Link>}
                  {page.nextHref && <Link {...inlineLink(page.nextHref, projectIssueFields)} scroll={false}>More project issues →</Link>}
                </Block>
              </>}</ViewSection></section>
            </StyledTableBodyCell></StyledTableBodyRow>}
          </Fragment>;
        })}
      </Table>}
      {!model.projects.length && !repositoryOnlyBreakage && <ParagraphSmall>No project results recorded on this page.</ParagraphSmall>}
      {renderPagination()}
    </>
  );
}
