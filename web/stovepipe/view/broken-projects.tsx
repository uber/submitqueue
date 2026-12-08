"use client";

import { Timestamp } from "@submitqueue/web-platform";
import { Block } from "baseui/block";
import { StyledTableBodyCell, StyledTableBodyRow } from "baseui/table-semantic";
import { ParagraphSmall } from "baseui/typography";
import type { BrokenProjectsModel } from "../entity/index.js";
import { Link, Table } from "./components.js";
import { useViewLinks } from "./view-sections.js";

export function BrokenProjects({ model }: { model: BrokenProjectsModel }) {
  const { inlineLink } = useViewLinks();
  return <section aria-label="Tracked project breakage">
    <ParagraphSmall color="contentSecondary">
      Last recorded project state. Tracking may lag behind validation; an empty list does not establish that every project is healthy.
    </ParagraphSmall>
    {model.projects.length ? <Table label="Broken projects" headers={["Project", "Broken since", "Opening request", "Last observed in"]}>
      {model.projects.map(project => <StyledTableBodyRow key={project.project}>
        <StyledTableBodyCell><Block $style={{ overflowWrap: "anywhere" }}><Link href={project.historyHref}>{project.project}</Link></Block></StyledTableBodyCell>
        <StyledTableBodyCell><Timestamp value={project.brokenSinceMs} /></StyledTableBodyCell>
        <StyledTableBodyCell><Link href={project.firstBrokenRequestHref}>{project.firstBrokenRequestId}</Link></StyledTableBodyCell>
        <StyledTableBodyCell><Link href={project.requestHref}>{project.requestId}</Link></StyledTableBodyCell>
      </StyledTableBodyRow>)}
    </Table> : <ParagraphSmall>{model.nextHref
      ? "No matching projects in this batch. More results are available."
      : "No tracked broken projects on this page."}</ParagraphSmall>}
    <Block as="nav" aria-label="Broken project pages" display="flex" flexWrap gridGap="scale500" paddingTop="scale400">
      {model.firstHref && <Link {...inlineLink(model.firstHref, ["page"])} scroll={false}>First projects</Link>}
      {model.nextHref && <Link {...inlineLink(model.nextHref, ["page"])} scroll={false}>Next projects →</Link>}
    </Block>
  </section>;
}
