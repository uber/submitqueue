import { describe, expect, it } from "vitest";
import { decodePathSegment } from "@submitqueue/web-platform/path-segment";
import { WebPaths } from "./paths";

describe("WebPaths", () => {
  it("keeps the queue and complete sqid readable in the request path", () => {
    const paths = new WebPaths();

    expect(paths.request("demo-queue", "demo-queue/42")).toBe(
      "/queue/demo-queue/request/demo-queue/42",
    );
  });

  it("uses only the host's opaque cursor while paging", () => {
    const paths = new WebPaths({ basePath: "/submitqueue/" });
    const href = paths.requests("demo queue", {
      pageToken: "opaque+/=",
    });

    expect(href).toBe(
      "/submitqueue/queue/demo%20queue?page=opaque%2B%2F%3D",
    );
  });

  it("canonicalizes repeated status predicates and omits a cursor for a fresh view", () => {
    const paths = new WebPaths({ basePath: "/sq" });
    expect(paths.requests("demo queue", { statuses: ["landed", "error", "landed", "cancelled"] }))
      .toBe("/sq/queue/demo%20queue?status=cancelled&status=error&status=landed");
    expect(paths.requests("demo queue", { statuses: [] })).toBe("/sq/queue/demo%20queue");
    expect(paths.requests("demo queue", { statuses: ["waiting_for_owner"], pageToken: "opaque+/=" }))
      .toBe("/sq/queue/demo%20queue?status=waiting_for_owner&page=opaque%2B%2F%3D");
  });

  it("URL-escapes reserved characters without interpreting the sqid", () => {
    const paths = new WebPaths();

    expect(paths.request("demo-queue", "opaque/id?query#fragment")).toBe(
      "/queue/demo-queue/request/opaque/id%3Fquery%23fragment",
    );
  });

  it.each([".", "..", "~.", "~value"])("round-trips %s without URL dot normalization", (id) => {
    const paths = new WebPaths();
    const url = new URL(paths.request(id, `${id}/42`), "https://example.test");
    const [scope, queue, resource, ...sqid] = url.pathname.slice(1).split("/").map(decodeURIComponent);
    expect(scope).toBe("queue");
    expect(resource).toBe("request");
    expect(decodePathSegment(queue!)).toBe(id);
    expect(sqid.map(decodePathSegment).join("/")).toBe(`${id}/42`);
  });

  it("makes the history view shareable without consuming part of an opaque ID", () => {
    expect(new WebPaths().request("demo-queue", "42", { view: "history" })).toBe("/queue/demo-queue/request/42?view=history");
  });

  it.each([
    ["/", "%2F"],
    ["/a/", "%2Fa%2F"],
    ["a//b", "a%2F%2Fb"],
    ["/..", "%2F.."],
  ])("escapes an ID with normalized-away empty segments: %s", (sqid, suffix) => {
    expect(new WebPaths().request("demo-queue", sqid)).toBe(`/queue/demo-queue/request/${suffix}`);
  });
});
