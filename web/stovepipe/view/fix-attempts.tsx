"use client";

import { Timestamp } from "@submitqueue/web-platform";
import { Block } from "baseui/block";
import { StyledLink } from "baseui/link";
import { StyledTableBodyCell, StyledTableBodyRow } from "baseui/table-semantic";
import { Tag } from "baseui/tag";
import { ParagraphSmall } from "baseui/typography";
import { useRef, type MouseEvent } from "react";
import type { FixAttemptsModel, ReadResult } from "../entity/index.js";
import { Link, Table } from "./components.js";
import { ViewSection, useViewLinks, useViewSearch, useViewSection, viewSectionHref } from "./view-sections.js";

export function FixAttempts({ routeKey, initial, active }: {
  routeKey: string;
  initial: ReadResult<FixAttemptsModel> | null;
  active: boolean;
}) {
  const initialSearch = new URLSearchParams(routeKey.split("?")[1]);
  const search = useViewSearch() ?? initialSearch;
  const { inlineLink } = useViewLinks();
  const href = viewSectionHref(routeKey, search, ["fixes"]);
  const initialHref = viewSectionHref(routeKey, initialSearch, ["fixes"]);
  const section = useViewSection("fix-attempts", href, href === initialHref ? initial : null, active);
  const results = useRef<HTMLDivElement>(null);
  if (!section.result && !active) return null;

  function fixPageLink(token: string) {
    const params = new URLSearchParams(search);
    params.set("view", "fix-attempts");
    if (token) params.set("fixes", token);
    else params.delete("fixes");
    const link = inlineLink(`${routeKey.split("?")[0]}?${params}`, ["fixes"]);
    if (!link.onClick) return link;
    return { ...link, onClick(event: MouseEvent<HTMLAnchorElement>) {
      if (event.defaultPrevented) return;
      link.onClick?.(event);
      if (event.defaultPrevented) results.current?.focus({ preventScroll: true });
    } };
  }
  const hasCursor = Boolean(search.get("fixes"));
  const retry = section.retry && (() => {
    results.current?.focus({ preventScroll: true });
    section.retry?.();
  });
  return <div ref={results} tabIndex={-1} role="group" aria-label="Fix attempt results">
    <ViewSection cacheKey={href} result={section.result} retry={retry} loading="Loading fix attempts…">
      {data => data && <>
        {data.attempts.length ? <Table label="Recorded fix attempts" headers={["Executor", "Fix ID", "Latest milestone", "Recorded times", "Change"]}>
          {data.attempts.map(attempt => {
            const latest = attempt.availableAtMs ? "Change available"
              : attempt.reportRecordedAtMs ? "Report recorded" : attempt.submittedAtMs ? "Submitted" : "Unknown";
            const times = [
              ["Submitted", attempt.submittedAtMs],
              ["Report recorded", attempt.reportRecordedAtMs],
              ["Change available", attempt.availableAtMs],
            ] as const;
            return <StyledTableBodyRow key={JSON.stringify([attempt.executorId, attempt.fixId])}>
              <StyledTableBodyCell $style={{ overflowWrap: "anywhere" }}>{attempt.executorId}</StyledTableBodyCell>
              <StyledTableBodyCell $style={{ overflowWrap: "anywhere" }}><code>{attempt.fixId}</code></StyledTableBodyCell>
              <StyledTableBodyCell><Tag closeable={false} kind={attempt.availableAtMs ? "positive" : "neutral"} size="small">{latest}</Tag></StyledTableBodyCell>
              <StyledTableBodyCell>
                {times.map(([label, time]) => time && <div key={label}>{label}: <Timestamp value={time} /></div>)}
              </StyledTableBodyCell>
              <StyledTableBodyCell $style={{ overflowWrap: "anywhere" }}>
                {attempt.changeHref ? <StyledLink href={attempt.changeHref}>{attempt.changeHref}</StyledLink> : "—"}
              </StyledTableBodyCell>
            </StyledTableBodyRow>;
          })}
        </Table> : <ParagraphSmall color="contentSecondary">
          {hasCursor || data.nextPageToken ? "No fix attempts on this page." : "No fix attempts recorded for this request. Older fix history may not be included."}
        </ParagraphSmall>}
        {(hasCursor || data.nextPageToken) && <Block as="nav" aria-label="Fix attempt pages" display="flex" flexWrap gridGap="scale500" paddingTop="scale400">
          {hasCursor && <Link {...fixPageLink("")} scroll={false}>First fix attempts</Link>}
          {data.nextPageToken && <Link {...fixPageLink(data.nextPageToken)} scroll={false}>Next fix attempts →</Link>}
        </Block>}
      </>}
    </ViewSection>
  </div>;
}
