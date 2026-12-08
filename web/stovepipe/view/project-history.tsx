"use client";

import { Timestamp } from "@submitqueue/web-platform";
import { Block } from "baseui/block";
import { StyledTableBodyCell, StyledTableBodyRow } from "baseui/table-semantic";
import { HeadingSmall, ParagraphSmall } from "baseui/typography";
import type { ProjectHistoryModel } from "../entity/index.js";
import { Link, Table } from "./components.js";
import { useViewLinks } from "./view-sections.js";
import { RecordedResult } from "./projects.js";

const stateSourceLabels = new Map([
  ["project_fact", "Project result"],
  ["baseline_unchanged", "Unchanged from green baseline"],
  ["repository_green", "Repository green"],
]);

export function ProjectHistory({ model }: { model: ProjectHistoryModel }) {
  const { inlineLink } = useViewLinks();
  const pageLink = (href: string) => model.project ? { href } : inlineLink(href, ["page"]);
  return <section aria-label="Project history">
    <HeadingSmall as="h2" marginTop="0">Project history</HeadingSmall>
    {model.project && <Block $style={{ overflowWrap: "anywhere" }}>{model.project}</Block>}
    <ParagraphSmall color="contentSecondary">
      Retained observations ordered by request acceptance, newest first. Observation timestamps are preserved, not used for ordering.
    </ParagraphSmall>
    <ParagraphSmall color="contentSecondary">
      Older history may be incomplete. Late observations can appear on earlier pages; return to the first page to refresh coverage.
    </ParagraphSmall>
    {model.entries.length ? <Table label="Project history observations" headers={[...(!model.project ? ["Project"] : []), "Time", "Recorded result", "Source", "Request"]}>
      {model.entries.map(entry => <StyledTableBodyRow key={JSON.stringify([entry.requestId, entry.project])}>
        {!model.project && <StyledTableBodyCell><Block $style={{ overflowWrap: "anywhere" }}><Link href={entry.historyHref}>{entry.project}</Link></Block></StyledTableBodyCell>}
        <StyledTableBodyCell><Timestamp value={entry.timestampMs} /></StyledTableBodyCell>
        <StyledTableBodyCell><RecordedResult degree={entry.degree} /></StyledTableBodyCell>
        <StyledTableBodyCell>{stateSourceLabels.get(entry.stateSource) ?? entry.stateSource}</StyledTableBodyCell>
        <StyledTableBodyCell><Link href={entry.requestHref}>{entry.requestId}</Link></StyledTableBodyCell>
      </StyledTableBodyRow>)}
    </Table> : <ParagraphSmall>No retained project observations on this page. This does not establish that projects were always healthy.</ParagraphSmall>}
    <Block as="nav" aria-label="Project history pages" display="flex" flexWrap gridGap="scale500" paddingTop="scale400">
      {model.firstHref && <Link {...pageLink(model.firstHref)}>First observations</Link>}
      {model.nextHref && <Link {...pageLink(model.nextHref)}>Next observations →</Link>}
    </Block>
  </section>;
}
