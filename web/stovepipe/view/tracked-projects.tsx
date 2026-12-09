"use client";

import { Block } from "baseui/block";
import { StyledTableBodyCell, StyledTableBodyRow } from "baseui/table-semantic";
import { ParagraphSmall } from "baseui/typography";
import type { ProjectsModel } from "../entity/index.js";
import { Link, Table } from "./components.js";
import { RecordedResult } from "./projects.js";
import { useViewLinks } from "./view-sections.js";

export function TrackedProjects({ model }: { model: ProjectsModel }) {
  const { inlineLink } = useViewLinks();
  return <section aria-label="Tracked projects">
    <ParagraphSmall color="contentSecondary">Only projects with a recorded state are listed. Tracking may lag validation.</ParagraphSmall>
    {model.projects.length ? <Table label="All projects" headers={["Project", "Recorded result", "Last observed in"]}>
      {model.projects.map(project => <StyledTableBodyRow key={project.project}>
        <StyledTableBodyCell><Block $style={{ overflowWrap: "anywhere" }}><Link href={project.historyHref}>{project.project}</Link></Block></StyledTableBodyCell>
        <StyledTableBodyCell><RecordedResult degree={project.degree} /></StyledTableBodyCell>
        <StyledTableBodyCell><Link href={project.requestHref}>{project.requestId}</Link></StyledTableBodyCell>
      </StyledTableBodyRow>)}
    </Table> : <ParagraphSmall>No tracked projects on this page.</ParagraphSmall>}
    <Block as="nav" aria-label="Tracked project pages" display="flex" flexWrap gridGap="scale500" paddingTop="scale400">
      {model.firstHref && <Link {...inlineLink(model.firstHref, ["page"])} scroll={false}>First projects</Link>}
      {model.nextHref && <Link {...inlineLink(model.nextHref, ["page"])} scroll={false}>Next projects →</Link>}
    </Block>
  </section>;
}
