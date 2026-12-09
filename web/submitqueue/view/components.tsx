"use client";

import { ErrorState } from "./error-state.js";
import { RequestCancellationControl } from "./cancellation.js";
import { useLastSuccessfulData } from "./last-successful-data.js";
import { Fact, PagedRequests, selectOverrides, Table, Timestamp, useNow, useWebNavigation } from "@submitqueue/web-platform";
import { styled, withStyle } from "baseui";
import { Block } from "baseui/block";
import { Button, KIND as BUTTON_KIND, SIZE } from "baseui/button";
import { Input } from "baseui/input";
import { KIND, Notification } from "baseui/notification";
import { Select } from "baseui/select";
import { Tag } from "baseui/tag";
import { StyledTableBodyCell, StyledTableBodyRow } from "baseui/table-semantic";
import { HeadingMedium, HeadingXSmall, LabelXSmall, ParagraphSmall, ParagraphXSmall } from "baseui/typography";
import { AccentLink, useWebApp, WebLink } from "./web-app.js";
import { useCallback, useEffect, useId, useMemo, useRef, useState, type ReactNode } from "react";
import Markdown from "react-markdown";
import type {
  ChangeDetailModel, HistoryEventModel, LoadResult, QueueModel, QueueRequestsModel, QueueStatusModel, RequestDependenciesModel, RequestDetailModel, RequestSummaryModel,
} from "../entity/index.js";
import { parseChangeUri, requestChangeLabels, requestChangeLinks, sourceReviewHref } from "../core/change.js";
import { rememberQueueReturn, RequestLink, useRequestReturn } from "./request-navigation.js";
import { formatElapsed, quantizeElapsed, requestDurationMs } from "../core/duration.js";
import { WebPaths } from "../core/paths.js";
import { filterableRequestStatuses, isTerminalStatus, requestStatusPresets, selectedRequestStatusPreset, statusDisplay } from "../core/status.js";
import { observedBuildAttempts, recordedCancellation, requestDiagnosis } from "../core/request-observations.js";

const MetadataRow = styled("div", ({ $theme }) => ({
  display: "grid",
  gridTemplateColumns: "minmax(0, 1fr)",
  gap: $theme.sizing.scale200,
  paddingTop: $theme.sizing.scale300,
  paddingBottom: $theme.sizing.scale300,
  [$theme.mediaQuery.medium]: {
    gridTemplateColumns: "minmax(100px, .35fr) minmax(0, 1fr)",
    gap: $theme.sizing.scale600,
  },
}));

const RequestViewLink = styled<typeof WebLink, { $active: boolean }>(WebLink, ({ $theme, $active }) => ({
  display: "inline-block",
  paddingTop: $theme.sizing.scale400,
  paddingBottom: $theme.sizing.scale400,
  textDecoration: "none",
  borderBottom: `2px solid ${$active ? $theme.colors.contentPrimary : "transparent"}`,
  ":hover": { textDecoration: "none" },
}));

const ChangeLink = styled(WebLink, ({ $theme }) => ({ ...$theme.typography.MonoParagraphXSmall }));

/** Secondary text for timestamps and column labels, smaller than the values beside it. */
function Secondary({ children }: { children: ReactNode }) {
  return <Block as="span" font="ParagraphXSmall" color="contentSecondary">{children}</Block>;
}

function Metadata({ values }: { values: Record<string, string> }) {
  return <Block as="dl" marginTop="scale500" marginBottom="0">{Object.entries(values).sort(([a], [b]) => a.localeCompare(b)).map(([key, value]) =>
    <MetadataRow key={key}><LabelXSmall as="dt" color="contentSecondary">{key}</LabelXSmall><ParagraphSmall as="dd" margin="0">{value}</ParagraphSmall></MetadataRow>
  )}</Block>;
}

export function RequestStatus({ status }: { status: string }) {
  const display = statusDisplay(status);
  const kind = ({ neutral: "neutral", success: "positive", danger: "negative", warning: "warning", progress: "accent" } as const)[display.tone];
  return <span className="sq-status" data-status={status || "unknown"} data-tone={display.tone}><Tag closeable={false} kind={kind} size="small">{display.label}</Tag></span>;
}

export function QueuePauseNotice({ status }: { status: QueueStatusModel | null }) {
  if (status === null) {
    return null;
  }
  if (status.kind !== "observed") {
    if (status.kind === "unsupported") {
      return <ParagraphXSmall color="contentSecondary">This server does not report whether the queue is paused.</ParagraphXSmall>;
    }
    return <Block as="section" aria-label="Queue status" marginBottom="scale600">
      <LabelXSmall as="h2" marginTop="0">Queue status unavailable</LabelXSmall>
      <ParagraphSmall marginBottom="0">Whether submissions or processing are paused could not be checked. Request lists and history may still be available.</ParagraphSmall>
    </Block>;
  }
  const frozen = status.freezeProcessing;
  const rejecting = status.rejectLands;
  const title = frozen ? (rejecting ? "Queue is paused" : "Queue is on hold") : "Queue is draining";
  const observed = <ParagraphXSmall color="contentSecondary" marginBottom="0">
    {status.queue} · Status read <Timestamp value={status.observedAtMs} />
  </ParagraphXSmall>;
  if (!rejecting && !frozen) {
    return <Block as="section" aria-label="Queue status" marginBottom="scale600">
      <ParagraphXSmall marginBottom="0" color="contentSecondary">Submissions and queue processing are not paused.</ParagraphXSmall>
      {observed}
    </Block>;
  }
  return <Block as="section" aria-label="Queue status" backgroundColor="backgroundWarningLight" padding="scale500" marginBottom="scale600">
    <LabelXSmall as="h2" marginTop="0">{title}</LabelXSmall>
    <ParagraphSmall marginBottom="0">
      {rejecting ? "New submissions are paused. " : "New submissions are allowed. "}
      {frozen
        ? "Further queue processing is on hold. Cancellation requests may wait until processing resumes; work and builds already running may continue."
        : "Accepted requests may continue processing."}
    </ParagraphSmall>
    {status.reason.trim() ? <Block font="ParagraphSmall" marginTop="scale500"
      overrides={{ Block: { style: { overflowWrap: "anywhere", minWidth: 0 } } }}>
      <Markdown skipHtml components={{
        img: () => null,
        a: ({ href, children }) => <AccentLink href={href}>{children}</AccentLink>,
      }}>{status.reason}</Markdown>
    </Block> : null}
    {observed}
  </Block>;
}

function RequestChanges({ request, links = {}, labels = {} }: {
  request: RequestSummaryModel; links?: Record<string, string>; labels?: Record<string, string>;
}) {
  const app = useWebApp();
  return <Block as="ul" padding="0" margin="0" aria-label="Changes" overrides={{ Block: { style: { listStyleType: "none" } } }}>{request.changeUris.map(uri => {
    const reference = parseChangeUri(uri);
    const sourceHref = reference ? sourceReviewHref(reference, app?.githubReviewHosts ?? []) : null;
    return <Block as="li" key={uri} font="MonoParagraphXSmall">
      {links[uri] ? <ChangeLink href={links[uri]}>{labels[uri] ?? uri}</ChangeLink> : <Block as="code" font="MonoParagraphXSmall">{labels[uri] ?? uri}</Block>}
      {sourceHref ? <Block font="ParagraphXSmall"><AccentLink href={sourceHref} target="_blank" rel="noopener noreferrer"
        aria-label={`Open source review for ${reference!.review} (opens in a new tab)`}>Open source review</AccentLink></Block> : null}
    </Block>;
  })}</Block>;
}

const QueueGrid = styled("ul", ({ $theme }) => ({
  display: "grid",
  gridTemplateColumns: "repeat(auto-fill, minmax(280px, 1fr))",
  gap: $theme.sizing.scale600,
  listStyleType: "none",
  padding: 0,
  margin: 0,
}));

const QueueCard = styled("li", ({ $theme }) => ({
  position: "relative",
  display: "flex",
  flexDirection: "column",
  gap: $theme.sizing.scale300,
  padding: $theme.sizing.scale700,
  border: `1px solid ${$theme.colors.borderOpaque}`,
  borderRadius: "8px",
  transitionProperty: "border-color, box-shadow",
  transitionDuration: $theme.animation.timing200,
  ":hover": { borderColor: $theme.colors.borderSelected, boxShadow: $theme.lighting.shadow400 },
  ":focus-within": { borderColor: $theme.colors.borderSelected, boxShadow: $theme.lighting.shadow400 },
}));

// Stretched over its card so the whole card is clickable while the queue name stays the one link and tab stop.
const QueueCardLink = withStyle(AccentLink, ({ $theme }) => ({
  color: $theme.colors.contentPrimary,
  textDecoration: "none",
  ":visited": { color: $theme.colors.contentPrimary },
  ":hover": { color: $theme.colors.contentPrimary, textDecoration: "none" },
  "::after": { content: '""', position: "absolute", inset: 0, borderRadius: "8px" },
}));

export function QueueDirectory({ queues, basePath }: { queues: readonly QueueModel[]; basePath?: string }) {
  const { Link } = useWebNavigation();
  const [search, setSearch] = useState("");
  const searchID = useId();
  const shown = queues.filter(queue => queue.name.toLowerCase().includes(search.trim().toLowerCase()));
  const paths = new WebPaths(basePath === undefined ? {} : { basePath });
  return <section className="sq-directory">
    <Block display="flex" justifyContent="space-between" alignItems="flex-end" flexWrap gridGap="scale600" marginBottom="scale800">
      <div>
        <HeadingMedium as="h1" marginTop="0" marginBottom="scale300">Queues</HeadingMedium>
        <ParagraphSmall margin="0" color="contentSecondary">Choose a queue to see its requests, newest first.</ParagraphSmall>
      </div>
      {queues.length > 0 ? <LabelXSmall as="span" color="contentSecondary">{queues.length === 1 ? "1 queue" : `${queues.length} queues`}</LabelXSmall> : null}
    </Block>
    {queues.length === 0 ? <ParagraphSmall color="contentSecondary">No queues are configured.</ParagraphSmall> : <>
      <Block maxWidth="480px" marginBottom="scale700"><LabelXSmall as="label" htmlFor={searchID}>Find a queue</LabelXSmall>
        <Input id={searchID} type="search" value={search} clearable onChange={event => setSearch(event.currentTarget.value)} /></Block>
      <ParagraphXSmall role="status" color="contentSecondary">{shown.length} of {queues.length} queues</ParagraphXSmall>
      {shown.length === 0 ? <ParagraphSmall color="contentSecondary">No queues match your search.</ParagraphSmall> :
      <QueueGrid>{shown.map(queue => <QueueCard key={queue.name}>
        <HeadingXSmall as="h2" margin="0"><QueueCardLink $as={Link ?? "a"} href={paths.requests(queue.name)}>{queue.name}</QueueCardLink></HeadingXSmall>
        {queue.description ? <ParagraphSmall margin="0" color="contentSecondary">{queue.description}</ParagraphSmall> : null}
        <Block as="span" aria-hidden="true" marginTop="auto" paddingTop="scale300" font="LabelXSmall" color="contentAccent">View requests →</Block>
      </QueueCard>)}</QueueGrid>}
      <Block marginTop="scale800"><RequestLookup queues={queues} {...(basePath === undefined ? {} : { basePath })} /></Block>
    </>}
  </section>;
}

export function RequestLookup({ queue, queues = [], basePath = "" }: {
  queue?: string; queues?: readonly QueueModel[]; basePath?: string;
}) {
  const app = useWebApp();
  const [selectedQueue, setSelectedQueue] = useState("");
  const [sqid, setSqid] = useState("");
  const inputID = useId();
  const selected = queue ?? selectedQueue;
  const paths = new WebPaths({ basePath });
  return <form aria-label="Find a request" onSubmit={event => {
    event.preventDefault();
    if (!selected || !sqid) return;
    rememberQueueReturn(selected, sqid, paths);
    const href = paths.request(selected, sqid);
    if (app) void app.navigate(href);
    else window.location.assign(href);
  }}>
    <Block display="flex" alignItems="flex-end" flexWrap gridGap="scale500">
      {!queue ? <Block width="280px" maxWidth="100%" font="LabelXSmall" color="contentSecondary">Queue
        <Select aria-label="Queue for request lookup" size="compact" clearable={false} overrides={selectOverrides}
          options={queues.map(item => ({ id: item.name, label: item.name }))}
          value={selectedQueue ? [{ id: selectedQueue, label: selectedQueue }] : []}
          onChange={({ value }) => setSelectedQueue(String(value[0]?.id ?? ""))} /></Block> : null}
      <Block width="280px" maxWidth="100%"><LabelXSmall as="label" htmlFor={inputID}>Request ID</LabelXSmall>
        <Input id={inputID} value={sqid} size="compact" required onChange={event => setSqid(event.currentTarget.value)} /></Block>
      <Button type="submit" size={SIZE.compact} kind={BUTTON_KIND.secondary} disabled={!selected || !sqid}>Open request</Button>
    </Block>
  </form>;
}

/** Trail from the queue directory to a queue, and on to `page` within it when given. */
export function QueueBreadcrumb({ queue, page, queueHref, basePath }: {
  queue: string; page?: string; queueHref?: string; basePath?: string;
}) {
  const paths = new WebPaths(basePath === undefined ? {} : { basePath });
  return <Block as="nav" display="flex" alignItems="center" flexWrap gridGap="scale500" marginBottom="scale600" aria-label="Breadcrumb">
    <WebLink href={paths.directory()}>Queues</WebLink><span>›</span>
    {page ? <><WebLink href={queueHref ?? paths.requests(queue)}>{queue}</WebLink><span>› {page}</span></> : <span aria-current="page">{queue}</span>}
  </Block>;
}

export interface RequestListProps {
  queue: string;
  requests: RequestSummaryModel[];
  basePath?: string;
  /** Whether no older requests remain to load; an empty list says so only once complete. */
  complete?: boolean;
  /** Whether the list is restricted to some statuses. */
  filtered?: boolean;
}

export function RequestList({ queue, requests, basePath, complete = true, filtered = false }: RequestListProps) {
  const paths = new WebPaths(basePath === undefined ? {} : { basePath });
  const changeLinks = requestChangeLinks(queue, requests, paths);
  const changeLabels = requestChangeLabels(requests);
  if (requests.length === 0) {
    return complete ? <ParagraphSmall color="contentSecondary">
      {filtered ? "No requests on this queue have the selected statuses." : "No requests have been received on this queue."}
    </ParagraphSmall> : null;
  }
  return <Table label={`Requests in ${queue}`} headers={["Request ID", "Status", "Changes", "Received", "Updated", "Duration"].map(header => <Secondary key={header}>{header}</Secondary>)}>
    {requests.map(request => <StyledTableBodyRow className="sq-request-list__item" key={request.sqid}>
      <StyledTableBodyCell><RequestLink queue={queue} sqid={request.sqid} {...(basePath === undefined ? {} : { basePath })}>{request.sqid}</RequestLink></StyledTableBodyCell>
      <StyledTableBodyCell><RequestStatus status={request.status} />{request.lastError ? <ParagraphXSmall color="contentNegative">{request.lastError}</ParagraphXSmall> : null}</StyledTableBodyCell>
      <StyledTableBodyCell><RequestChanges request={request} links={changeLinks} labels={changeLabels} /></StyledTableBodyCell>
      <StyledTableBodyCell><Secondary><Timestamp value={request.receivedAtMs} /></Secondary></StyledTableBodyCell>
      <StyledTableBodyCell><Secondary>{request.updatedAtMs === null ? "—" : <Timestamp value={request.updatedAtMs} />}</Secondary></StyledTableBodyCell>
      <StyledTableBodyCell><Secondary><RequestDuration request={request} /></Secondary></StyledTableBodyCell>
    </StyledTableBodyRow>)}
  </Table>;
}

const requestSqid = (request: RequestSummaryModel) => request.sqid;

/** A queue's requests from `result`, loading older pages through the enclosing `RequestPagesProvider`. */
export function QueueRequests({ queue, result, routeKey, basePath, filtered = false, readAtMs = null }: {
  queue: string;
  result: LoadResult<QueueRequestsModel>;
  /** Identity of the list for retained rows and scroll position. */
  routeKey: string;
  basePath?: string;
  filtered?: boolean;
  readAtMs?: number | null;
}) {
  return <LastSuccessfulData result={result} readAtMs={readAtMs} label="Requests">{data =>
    <PagedRequests initial={data} routeKey={routeKey} requestKey={requestSqid} replaceOnRefresh={filtered}>
      {(requests, complete) => <RequestList queue={queue} requests={requests} complete={complete} filtered={filtered}
        {...(basePath === undefined ? {} : { basePath })} />}
    </PagedRequests>}
  </LastSuccessfulData>;
}

export function QueueStatusPresets({ queue, statuses, basePath }: {
  queue: string; statuses: readonly string[]; basePath?: string;
}) {
  const paths = new WebPaths(basePath === undefined ? {} : { basePath });
  const selected = selectedRequestStatusPreset(statuses);
  return <Block as="nav" display="flex" flexWrap gridGap="scale700" marginBottom="scale600" aria-label="Request views">
    {requestStatusPresets.map(preset => <RequestViewLink key={preset.label} $active={selected === preset.label}
      href={paths.requests(queue, { statuses: preset.statuses })}
      aria-current={selected === preset.label ? "page" : undefined}>{preset.label}</RequestViewLink>)}
  </Block>;
}

/**
 * Restricts a queue list to selected statuses by navigating to its filtered URL; renders nothing outside a `WebApp`.
 * The menu renders in BaseUI's layer rather than inline: the request table's sticky header would otherwise cover it.
 */
export function QueueStatusFilter({ queue, statuses, basePath }: { queue: string; statuses: readonly string[]; basePath?: string }) {
  const app = useWebApp();
  if (!app) {
    return null;
  }
  const paths = new WebPaths(basePath === undefined ? {} : { basePath });
  const options = [...new Set([...filterableRequestStatuses, ...statuses])].map(status => ({ id: status, label: statusDisplay(status).label }));
  return <Block width="360px" maxWidth="100%" font="LabelXSmall" color="contentSecondary">Statuses
    <Select aria-label="Filter requests by status" size="compact" multi placeholder="All statuses" overrides={selectOverrides}
      options={options} value={options.filter(option => statuses.includes(option.id))}
      onChange={({ value }) => void app.navigate(paths.requests(queue, { statuses: value.map(option => String(option.id)).sort() }))} />
  </Block>;
}

function HistoryValue({ item }: { item: HistoryEventModel }) {
  if (item.type === "status" && item.status !== null) {
    return <RequestStatus status={item.status} />;
  }
  return <Tag closeable={false} kind="accent" size="small">{item.type === "event" && item.event !== null ? statusDisplay(item.event).label : "Unknown event"}</Tag>;
}

function LiveDuration({ request }: { request: RequestSummaryModel }) {
  const select = useCallback((nowMs: number) => quantizeElapsed(requestDurationMs(request, nowMs) ?? 0), [request]);
  const ms = useNow(select);
  return ms === null ? "—" : formatElapsed(ms);
}

/** Time from receipt to the terminal status, ticking while the request is in flight; `—` when unknown. */
export function RequestDuration({ request }: { request: RequestSummaryModel }) {
  if (!isTerminalStatus(request.status)) {
    return <LiveDuration request={request} />;
  }
  const ms = requestDurationMs(request, 0);
  return ms === null ? "—" : formatElapsed(ms);
}

export function RequestHistory({ events }: { events: HistoryEventModel[] }) {
  const [filter, setFilter] = useState("all");
  const [menuMountNode, setMenuMountNode] = useState<HTMLElement | null>(null);
  const filters = [{ id: "all", label: "All events" }, { id: "status", label: "Lifecycle" }, { id: "event", label: "Occurrence events" }];
  const shown = events.filter(event => filter === "all" || event.type === filter);
  return <section ref={setMenuMountNode}>
    <Block display="flex" justifyContent="space-between" alignItems="center" flexWrap gridGap="scale600" marginBottom="scale600"><HeadingXSmall as="h2" marginTop="0">Request history</HeadingXSmall><Block width="320px" maxWidth="100%" font="LabelXSmall" color="contentSecondary">Show<Select aria-label="Show events" size="compact" clearable={false} overrides={selectOverrides} {...(menuMountNode ? { mountNode: menuMountNode } : {})}
      options={filters} value={filters.filter(option => option.id === filter)}
      onChange={({ value }) => setFilter(String(value[0]?.id ?? "all"))} /></Block></Block>
    {events.length === 0 ? <ParagraphSmall color="contentSecondary">No history has been retained for this request.</ParagraphSmall> :
      shown.length === 0 ? <ParagraphSmall role="status" color="contentSecondary">No events match this filter.</ParagraphSmall> :
      <Block as="ol" padding="0" overrides={{ Block: { style: { listStyleType: "none" } } }} role="list" aria-label="Request history">{shown.map((item, index) =>
        <Block as="li" className="sq-history__item" key={`${item.timestampMs}-${index}`} display="grid"
          gridTemplateColumns={["minmax(0, 1fr)", "minmax(0, 1fr)", "220px minmax(0, 1fr)"]}
          gridGap="scale300" paddingTop="scale500" paddingBottom="scale500"
          overrides={{ Block: { style: ({ $theme }) => ({ borderBottom: `1px solid ${$theme.colors.borderOpaque}` }) } }}>
          <div>
            <Secondary><Timestamp value={item.timestampMs} /></Secondary>
            {index > 0 ? <ParagraphXSmall margin="0" color="contentSecondary">+{formatElapsed(item.timestampMs - shown[index - 1]!.timestampMs)}</ParagraphXSmall> : null}
          </div>
          <div>
            <details><summary><HistoryValue item={item} /> <LabelXSmall as="span" color="contentSecondary">{item.type === "status" ? "Lifecycle" : item.type === "event" ? "Occurrence" : "Unknown"}</LabelXSmall></summary>
              {Object.keys(item.metadata).length ? <Metadata values={item.metadata} /> : <ParagraphXSmall color="contentSecondary">No additional metadata.</ParagraphXSmall>}
            </details>
            {item.lastError ? <ParagraphXSmall marginBottom="0" color="contentNegative" role="alert">{item.lastError}</ParagraphXSmall> : null}
          </div>
        </Block>
      )}</Block>}
    <ParagraphXSmall color="contentSecondary" aria-live="polite">{shown.length} displayed events · oldest first</ParagraphXSmall>
  </section>;
}

function ReadFreshness({ readAtMs, stale, label = "Data" }: { readAtMs: number | null; stale: boolean; label?: string }) {
  if (readAtMs === null && !stale) return null;
  return <ParagraphXSmall color="contentSecondary" role="status">
    {stale ? "Showing the last successful snapshot (stale); updates are unavailable. " : null}
    {readAtMs !== null ? <>{label} last read: <Timestamp value={readAtMs} />.</> : null}
  </ParagraphXSmall>;
}

/** Keeps successful data and its read time visible while a failure is retryable. */
export function LastSuccessfulData<T>({ result, fallback = null, readAtMs = null, label, children }: {
  result: LoadResult<T>;
  /** Rendered when there is no data to show. */
  fallback?: ReactNode;
  readAtMs?: number | null;
  label?: string;
  children: (data: T, readAtMs: number | null) => ReactNode;
}) {
  const snapshot = useLastSuccessfulData(result, readAtMs);
  return <>
    {!result.ok ? <ErrorState compact={snapshot.data !== undefined} error={result.error} /> : null}
    {snapshot.data !== undefined ? <>
      <ReadFreshness readAtMs={snapshot.readAtMs} stale={!result.ok} {...(label ? { label } : {})} />
      {children(snapshot.data, snapshot.readAtMs)}
    </> : fallback}
  </>;
}

function CopyControls({ id }: { id: string }) {
  const [message, setMessage] = useState("");
  const copyValue = async (value: string, label: string) => {
    try {
      await navigator.clipboard.writeText(value);
      setMessage(`${label} copied`);
    } catch {
      setMessage("Copy unavailable. Select the ID or copy the browser address.");
    }
  };
  return <Block display="flex" alignItems="center" flexWrap gridGap="scale500">
    <Button kind={BUTTON_KIND.secondary} size={SIZE.compact} onClick={() => void copyValue(id, "ID")}>Copy ID</Button>
    <Button kind={BUTTON_KIND.secondary} size={SIZE.compact} onClick={() => void copyValue(window.location.href, "Link")}>Copy link</Button>
    <Block as="span" role="status" width="100%" display={message ? "block" : "none"} font="ParagraphXSmall" color="contentSecondary">{message}</Block>
  </Block>;
}

export interface RequestDetailProps {
  model: RequestDetailModel;
  view?: "summary" | "history";
  basePath?: string;
  backHref?: string;
  summaryHref?: string;
  historyHref?: string;
  changeLinks?: Record<string, string>;
  changeLabels?: Record<string, string>;
  controls?: ReactNode;
  readAtMs?: number | null;
  current?: boolean;
  queueStatus?: QueueStatusModel | null;
}

function RequestDiagnosis({ model, paths }: { model: RequestDetailModel; paths: WebPaths }) {
  const diagnosis = requestDiagnosis(model.request);
  const cancellation = recordedCancellation(model.history);
  const cancellationReason = cancellation?.metadata.reason ||
    ((model.request.status === "cancelled" || model.request.status === "cancelling") ? model.request.metadata.reason : undefined);
  if (!diagnosis && !cancellation && model.request.status !== "cancelling" && model.request.status !== "cancelled") {
    return null;
  }
  return <Block as="section" aria-label="Request diagnosis" marginBottom="scale700">
    {diagnosis ? <>
      <HeadingXSmall as="h2" marginTop="0">{diagnosis.title}</HeadingXSmall>
      <ParagraphSmall>{diagnosis.guidance}</ParagraphSmall>
      {diagnosis.duplicateOf ? <ParagraphSmall>Original request: <WebLink href={paths.request(model.request.queue, diagnosis.duplicateOf)}>{diagnosis.duplicateOf}</WebLink></ParagraphSmall> : null}
      {diagnosis.conflictingFiles.length ? <><ParagraphSmall>Reported conflicting files (this list may be incomplete):</ParagraphSmall>
        <Block as="ul">{diagnosis.conflictingFiles.map((file, index) => <li key={index}><code>{file}</code></li>)}</Block></> : null}
    </> : null}
    {cancellation || model.request.status === "cancelling" || model.request.status === "cancelled" ? <>
      <HeadingXSmall as="h2">Cancellation</HeadingXSmall>
      <ParagraphSmall>{model.request.status === "cancelled" ? "The request was cancelled." :
        model.request.status === "cancelling" ? "Cancellation was requested, but is not confirmed. Work may still land." :
          `Cancellation was requested. The current request status is ${statusDisplay(model.request.status).label}; the cancellation intent is not its outcome.`}</ParagraphSmall>
      {cancellationReason ? <ParagraphSmall>Recorded reason: {cancellationReason}</ParagraphSmall> : null}
    </> : null}
  </Block>;
}

const buildOutcomeLabels = {
  passed: "Passed", failed: "Failed", cancelled: "Cancelled", conflicting: "Conflicting outcomes recorded",
};

function ObservedBuilds({ model }: { model: RequestDetailModel }) {
  const attempts = observedBuildAttempts(model.history);
  const pathEvents = model.history.filter(item => item.type === "event" && (item.event === "waiting" || item.event === "invalidated"));
  return <Block as="section" aria-label="Observed builds" marginTop="scale700" marginBottom="scale700">
    <HeadingXSmall as="h2">Observed builds</HeadingXSmall>
    <ParagraphSmall color="contentSecondary">Recorded observations, not live build or dependency status.</ParagraphSmall>
    {attempts.length ? <Block as="ol" display="grid" gridTemplateColumns={["minmax(0, 1fr)", "minmax(0, 1fr)", "repeat(2, minmax(0, 1fr))"]} gridGap="scale500" padding="0"
      overrides={{ Block: { style: { listStyleType: "none" } } }} role="list" aria-label="Build attempts">{attempts.map((attempt, index) =>
      <Block as="li" key={attempt.key} padding="scale500" backgroundColor="backgroundSecondary">
        <ParagraphSmall marginBottom="scale200"><strong>{attempt.attempt ? `Attempt ${attempt.attempt}` : `Observed build ${index + 1}`}</strong> · {attempt.outcome === null ? "Outcome not recorded" : buildOutcomeLabels[attempt.outcome]}</ParagraphSmall>
        <ParagraphXSmall color="contentSecondary" marginTop="0">Observed <Timestamp value={attempt.observedAtMs} /></ParagraphXSmall>
        {attempt.buildURL ? <AccentLink href={attempt.buildURL} target="_blank" rel="noopener noreferrer" aria-label={`Open build ${attempt.buildID ?? index + 1} (new tab)`}>Open build (new tab)</AccentLink> :
          <ParagraphXSmall color="contentSecondary">No usable build link was recorded.</ParagraphXSmall>}
        {attempt.batchID || attempt.pathID || attempt.buildID || attempt.attempt ? <Block as="details" marginTop="scale300"><summary>Build details</summary><Metadata values={{
          ...(attempt.batchID ? { batch_id: attempt.batchID } : {}),
          ...(attempt.pathID ? { path_id: attempt.pathID } : {}),
          ...(attempt.buildID ? { build_id: attempt.buildID } : {}),
          ...(attempt.attempt ? { attempt: attempt.attempt } : {}),
        }} /></Block> : <ParagraphXSmall color="contentSecondary">Build identifiers were not recorded.</ParagraphXSmall>}
      </Block>
    )}</Block> : <ParagraphSmall color="contentSecondary">{model.historyError ? "Build observations are unavailable because history could not be loaded." : "No build observations are present in the retained history."}</ParagraphSmall>}
    {pathEvents.length ? <Block as="ul" aria-label="Path observations">{pathEvents.map((item, index) =>
      <Block as="li" key={`${item.timestampMs}-${index}`} marginBottom="scale300"><ParagraphSmall>
        {item.metadata.path_id ? <>Path <code>{item.metadata.path_id}</code>: </> : "An unspecified path: "}
        {item.event === "waiting" ? "was observed waiting for dependencies." : "was observed invalidated; it could no longer support landing."}
        {" "}<Timestamp value={item.timestampMs} />
      </ParagraphSmall></Block>
    )}</Block> : null}
  </Block>;
}

function DependencyEvidenceMessage({ stale = false }: { stale?: boolean }) {
  return <ParagraphSmall color="contentSecondary" role="status">{stale
    ? "The dependency snapshot is stale. Refresh the page to check again."
    : "Dependency information is unavailable. Other request details are still available."}</ParagraphSmall>;
}

function VerifiedDependencyEvidence({ observation, queue, paths, restoreFocus }: {
  observation: Extract<RequestDependenciesModel, { state: "waiting" | "not_reported" }>;
  queue: string;
  paths: WebPaths;
  restoreFocus(): void;
}) {
  const observedAtMs = observation.observedAtMs;
  // A fresh response can be newer than the shared clock's last one-second tick.
  const selectFreshness = useCallback((nowMs: number) => {
    if (Date.now() < observedAtMs) return "unavailable";
    return nowMs - observedAtMs >= 30_000 ? "stale" : "fresh";
  }, [observedAtMs]);
  const freshness = useNow(selectFreshness);
  useEffect(restoreFocus, [freshness, restoreFocus]);
  if (freshness === "stale" || freshness === "unavailable") {
    return <DependencyEvidenceMessage stale={freshness === "stale"} />;
  }
  if (observation.state === "not_reported") {
    return <>
      <ParagraphSmall>No dependency wait was reported in this snapshot. Other work may still be in progress.</ParagraphSmall>
      <ParagraphXSmall color="contentSecondary">Snapshot as of <Timestamp value={observation.observedAtMs} /></ParagraphXSmall>
    </>;
  }
  const batchLabels = { created: "Created", speculating: "Speculating", landing: "Landing", cancelling: "Cancelling" } as const;
  return <>
    <ParagraphSmall>One tested path is waiting for these batches to finish.</ParagraphSmall>
    <Block as="ul" paddingLeft="scale700" aria-label="Waiting requests">
      {observation.dependencies.map(dependency =>
        <Block as="li" key={dependency.sqid} marginBottom="scale400" overrides={{ Block: { style: { overflowWrap: "anywhere" } } }}>
          <WebLink href={paths.request(queue, dependency.sqid)}>{dependency.sqid}</WebLink>
          <Secondary> · Batch {dependency.batchId}: {batchLabels[dependency.batchState]}</Secondary>
        </Block>)}
    </Block>
    <ParagraphXSmall color="contentSecondary">Snapshot as of <Timestamp value={observation.observedAtMs} />. This is not a landing estimate.</ParagraphXSmall>
    <details><summary>Observation details</summary><Block as="p" font="ParagraphXSmall" overrides={{ Block: { style: { overflowWrap: "anywhere" } } }}>Tested path: <code>{observation.pathId}</code></Block></details>
  </>;
}

function RequestDependencies({ observation, status, queue, paths, focusRequest }: {
  observation: RequestDependenciesModel | undefined;
  status: string;
  queue: string;
  paths: WebPaths;
  focusRequest(): void;
}) {
  const region = useRef<HTMLElement | null>(null);
  const focused = useRef<HTMLElement | null>(null);
  const restoreFocus = useCallback(() => {
    if (focused.current && !focused.current.isConnected && document.activeElement === document.body) {
      focused.current = null;
      if (region.current) {
        region.current.focus({ preventScroll: true });
      } else {
        focusRequest();
      }
    }
  }, [focusRequest]);
  useEffect(restoreFocus, [observation, status, restoreFocus]);
  if (status !== "speculating") {
    return null;
  }
  return <Block as="section" className="sq-request-dependencies" tabIndex={-1}
    aria-label="What this request is waiting for" ref={node => { region.current = node; }}
    onFocusCapture={event => { if (event.target instanceof HTMLElement) focused.current = event.target; }}
    onBlurCapture={event => {
      focused.current = event.relatedTarget instanceof HTMLElement && region.current?.contains(event.relatedTarget) ? event.relatedTarget : null;
    }}
    padding="scale600" backgroundColor="backgroundSecondary" marginBottom="scale600">
    <HeadingXSmall as="h2" marginTop="0">What it&apos;s waiting for</HeadingXSmall>
    {observation?.state === "waiting" || observation?.state === "not_reported"
      ? <VerifiedDependencyEvidence observation={observation} queue={queue} paths={paths} restoreFocus={restoreFocus} />
      : <DependencyEvidenceMessage stale={observation?.state === "stale"} />}
  </Block>;
}

export function RequestDetail({ model, view = "summary", basePath, backHref, summaryHref, historyHref, changeLinks, changeLabels, controls, readAtMs = null, current = true, queueStatus = null }: RequestDetailProps) {
  const { request } = model;
  const article = useRef<HTMLElement | null>(null);
  const focusRequest = useCallback(() => article.current?.focus({ preventScroll: true }), []);
  const paths = new WebPaths(basePath === undefined ? {} : { basePath });
  const returnNavigation = useRequestReturn(request.queue, request.sqid, paths, backHref ?? paths.requests(request.queue), view);
  const historyResult = useMemo<LoadResult<HistoryEventModel[]>>(() => model.historyError
    ? { ok: false, error: model.historyError } : { ok: true, data: model.history }, [model.history, model.historyError]);
  const history = useLastSuccessfulData(historyResult, readAtMs);
  const latest = history.data?.at(-1);
  return <Block as="article" className="sq-request-detail" tabIndex={-1} aria-label={`Request ${request.sqid}`}
    ref={node => { article.current = node; }}>
    <QueueBreadcrumb queue={request.queue} page="Request" {...(basePath === undefined ? {} : { basePath })} queueHref={returnNavigation.href} />
    <Block as="header" display="flex" justifyContent="space-between" alignItems="flex-start" flexWrap gridGap="scale600" marginBottom="scale600"><div><HeadingMedium as="h1" marginTop="0" marginBottom="scale300">{request.sqid}</HeadingMedium><RequestStatus status={request.status} /></div><Block display="flex" alignItems="flex-start" flexWrap gridGap="scale500"><CopyControls id={request.sqid} />{controls}</Block></Block>
    <QueuePauseNotice status={queueStatus} />
    {request.lastError ? <Notification kind={KIND.negative} overrides={{ Body: { props: { role: "alert" }, style: { width: "auto" } } }}>{request.lastError}</Notification> : null}
    <RequestCancellationControl request={request} current={current} />
    <Block as="nav" display="flex" alignItems="center" flexWrap gridGap="scale700" marginBottom="scale600" aria-label="Request views"
      overrides={{ Block: { style: ({ $theme }) => ({ borderBottom: `1px solid ${$theme.colors.borderOpaque}` }) } }}>
      <RequestViewLink $active={view === "summary"} aria-current={view === "summary" ? "page" : undefined} onClick={view === "summary" ? undefined : returnNavigation.rememberTab} href={summaryHref ?? paths.request(request.queue, request.sqid)}>
        <Block as="span" font={view === "summary" ? "LabelMedium" : "ParagraphMedium"} color={view === "summary" ? "contentPrimary" : "contentSecondary"}>Summary</Block>
      </RequestViewLink>
      <RequestViewLink $active={view === "history"} aria-current={view === "history" ? "page" : undefined} onClick={view === "history" ? undefined : returnNavigation.rememberTab} href={historyHref ?? paths.request(request.queue, request.sqid, { view: "history" })}>
        <Block as="span" font={view === "history" ? "LabelMedium" : "ParagraphMedium"} color={view === "history" ? "contentPrimary" : "contentSecondary"}>History{model.historyError ? "" : ` (${model.history.length})`}</Block>
      </RequestViewLink>
    </Block>
    {model.historyError ? <ErrorState compact={history.data !== undefined} error={model.historyError} /> : null}
    {history.data !== undefined ? <ReadFreshness readAtMs={history.readAtMs} stale={model.historyError !== null} label="History" /> : null}
    {view === "history" ? history.data !== undefined ? <RequestHistory events={history.data} /> : null :
      <><RequestDiagnosis model={model} paths={paths} /><ObservedBuilds model={model} />
      <Block display="grid" gridTemplateColumns={["minmax(0, 1fr)", "minmax(0, 1fr)", "repeat(2, minmax(0, 1fr))"]} gridGap="scale700"><Block as="dl" margin="0" aria-label="Request details">
        <Fact label="Queue">{request.queue}</Fact><Fact label="Request ID">{request.sqid}</Fact>
        <Fact label="Received"><Timestamp value={request.receivedAtMs} /></Fact>
        <Fact label="Updated">{request.updatedAtMs === null ? "Not reported" : <Timestamp value={request.updatedAtMs} />}</Fact>
        <Fact label="Duration"><RequestDuration request={request} /></Fact>
        <Fact label="Last recorded event">{model.historyError ? "History unavailable" : latest ? <><HistoryValue item={latest} /> <Timestamp value={latest.timestampMs} /></> : "No retained events"}</Fact>
        <Fact label="Last error">{request.lastError ?? "None reported"}</Fact>
      </Block><div><RequestDependencies observation={model.dependencyObservation} status={request.status} queue={request.queue} paths={paths} focusRequest={focusRequest} />
        <Block as="section" padding="scale600" backgroundColor="backgroundSecondary" marginBottom="scale600"><HeadingXSmall as="h2" marginTop="0">Changes</HeadingXSmall><RequestChanges request={request} {...(changeLinks ? { links: changeLinks } : {})} {...(changeLabels ? { labels: changeLabels } : {})} /></Block>
        <Block as="details" padding="scale600" backgroundColor="backgroundSecondary"><summary>Request metadata</summary>{Object.keys(request.metadata).length ? <Metadata values={request.metadata} /> : <ParagraphXSmall color="contentSecondary">No additional metadata.</ParagraphXSmall>}</Block>
      </div></Block></>}
    {view === "summary" && model.historyError === null ?
      <Block as="ol" display="flex" flexWrap gridGap="scale400" padding="0" marginTop="scale700" font="ParagraphXSmall" color="contentSecondary"
        overrides={{ Block: { style: { listStyleType: "none" } } }} role="list" aria-label="Observed lifecycle transitions">
        {model.history.filter(event => event.type === "status" && event.status !== null).map((event, index) =>
          <Block as="li" display="flex" alignItems="center" gridGap="scale400" key={`${event.timestampMs}-${index}`}>
            {index > 0 ? <span aria-hidden="true">›</span> : null}{statusDisplay(event.status!).label}
          </Block>
        )}
      </Block> : null}
  </Block>;
}

export function RequestDetailView({ result, ...props }: Omit<RequestDetailProps, "model"> & {
  result: LoadResult<RequestDetailModel>;
}) {
  return <LastSuccessfulData result={result} readAtMs={props.readAtMs ?? null} label="Request summary" fallback={props.controls}>
    {(data, readAtMs) => <RequestDetail model={result.ok ? data : { ...data, dependencyObservation: { state: "stale" } }} {...props} readAtMs={readAtMs} current={result.ok} />}
  </LastSuccessfulData>;
}

export interface ChangeSubmissionsProps {
  model: ChangeDetailModel;
  basePath?: string;
}

export function ChangeSubmissions({ model, basePath }: ChangeSubmissionsProps) {
  const app = useWebApp();
  const [menuMountNode, setMenuMountNode] = useState<HTMLElement | null>(null);
  const paths = new WebPaths(basePath === undefined ? {} : { basePath });
  const versions = [...new Map(model.submissions.map(item => [item.versionHref, item.version])).entries()];
  const selectedVersion = model.pinnedVersion === null ? model.logicalHref :
    model.submissions.find(item => item.version === model.pinnedVersion)?.versionHref;
  const versionOptions = [{ id: model.logicalHref ?? "", label: "All submitted versions" }, ...versions.map(([href, version]) => ({ id: href, label: version }))];
  const sourceHref = model.provider === "GitHub" ? sourceReviewHref({
    scheme: "github", host: model.host, repository: model.repository, review: model.review,
  }, app?.githubReviewHosts ?? []) : null;
  return <section className="sq-change-detail" ref={setMenuMountNode}>
    <QueueBreadcrumb queue={model.queue} page="Change" {...(basePath === undefined ? {} : { basePath })} />
    <HeadingMedium as="h1" marginTop="0" marginBottom="scale300">{model.review}</HeadingMedium><ParagraphXSmall color="contentSecondary">{model.pinnedVersion ? `Submitted version: ${model.pinnedVersion}` : "Submissions across versions"}</ParagraphXSmall>
    {sourceHref ? <ParagraphSmall><AccentLink href={sourceHref} target="_blank" rel="noopener noreferrer"
      aria-label={`Open source review for ${model.review} (opens in a new tab)`}>Open source review</AccentLink></ParagraphSmall> : null}
    {model.pagination ? <ParagraphXSmall color="contentSecondary" role="status">
      Showing matches from this page of queue requests only.
      {model.pagination.nextHref ? " More queue requests remain to be searched." : " The history scan is complete for this receipt window."}
    </ParagraphXSmall> : null}
    <Block as="dl" display="flex" flexWrap gridGap="scale600" padding="scale600" backgroundColor="backgroundSecondary" marginTop="scale600" marginBottom="scale600"><div><LabelXSmall as="dt" color="contentSecondary">Provider</LabelXSmall><ParagraphSmall as="dd" marginLeft="0">{model.provider}</ParagraphSmall></div><div><LabelXSmall as="dt" color="contentSecondary">Host</LabelXSmall><ParagraphSmall as="dd" marginLeft="0">{model.host}</ParagraphSmall></div><div><LabelXSmall as="dt" color="contentSecondary">Repository</LabelXSmall><ParagraphSmall as="dd" marginLeft="0">{model.repository || "—"}</ParagraphSmall></div><div><LabelXSmall as="dt" color="contentSecondary">Queue</LabelXSmall><ParagraphSmall as="dd" marginLeft="0">{model.queue}</ParagraphSmall></div></Block>
    <Block display="flex" justifyContent="space-between" alignItems="center" flexWrap gridGap="scale600" marginBottom="scale600"><HeadingXSmall as="h2" marginTop="0">Submission history</HeadingXSmall>
      {model.logicalHref && app && versions.length > 0 ?
        <Block width="320px" maxWidth="100%" font="LabelXSmall" color="contentSecondary">Submitted version<Select aria-label="Filter submissions by version" size="compact" clearable={false} overrides={selectOverrides} {...(menuMountNode ? { mountNode: menuMountNode } : {})}
          options={versionOptions} value={versionOptions.filter(option => option.id === selectedVersion)}
          onChange={({ value }) => { if (value[0]?.id) void app.navigate(String(value[0].id)); }} /></Block> :
        model.pinnedVersion !== null && model.logicalHref ? <WebLink href={model.logicalHref}>All submitted versions</WebLink> : null}
    </Block>
    {model.window ? <ParagraphXSmall color="contentSecondary">Receipt window: <Timestamp value={model.window.fromMs} /> — <Timestamp value={model.window.toMs} />. This is not unlimited retained history.</ParagraphXSmall> : <ParagraphXSmall color="contentSecondary">Retained submissions for this exact version</ParagraphXSmall>}
    {model.submissions.length === 0 ? <ParagraphSmall color="contentSecondary">{model.pagination ? "No submissions were found on this page." : "No submissions were found in this scope."}</ParagraphSmall> :
      <Table label="Change submissions" headers={["Request", "Submitted version", "Received", "Status"]}>
        {model.submissions.map(item => <StyledTableBodyRow key={item.request.sqid}><StyledTableBodyCell><WebLink href={paths.request(model.queue, item.request.sqid)}>{item.request.sqid}</WebLink></StyledTableBodyCell>
          <StyledTableBodyCell><WebLink aria-label={item.version} title={item.version} href={item.versionHref}>{item.version.length > 20 ? `${item.version.slice(0, 8)}…${item.version.slice(-4)}` : item.version}</WebLink></StyledTableBodyCell><StyledTableBodyCell><Timestamp value={item.request.receivedAtMs} /></StyledTableBodyCell>
          <StyledTableBodyCell><RequestStatus status={item.request.status} />{item.request.lastError ? <ParagraphXSmall color="contentNegative">{item.request.lastError}</ParagraphXSmall> : null}</StyledTableBodyCell></StyledTableBodyRow>)}</Table>}
    <ParagraphXSmall color="contentSecondary">{model.submissions.length} requests{model.pagination ? " on this page" : ""} · newest received first · repeated submissions remain separate</ParagraphXSmall>
    {model.pagination ? <Block as="nav" display="flex" alignItems="center" flexWrap gridGap="scale500" marginTop="scale500" aria-label="Change history pagination">
      {model.pagination.nextHref ? <WebLink href={model.pagination.nextHref}>Continue history scan</WebLink> : null}
      {model.pagination.latestHref ? <WebLink href={model.pagination.latestHref}>Latest history</WebLink> : null}
    </Block> : null}
  </section>;
}
