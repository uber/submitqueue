import { describe, expect, it } from "vitest";
import { changeHref, parseChangePath, parseChangeUri, requestChangeLabels, requestChangeLinks, sourceReviewHref } from "./change";
import { parseRoute } from "./route.js";
import type { RequestSummaryModel } from "../entity/index.js";

const sha = "0123456789abcdef0123456789abcdef01234567";

describe("readable change identity", () => {
  it.each([
    [`github://github.com/uber/submitqueue/pull/123/${sha}`, `/queue/demo-queue/change/github/github.com/uber/submitqueue/pull/123/${sha}`],
    ["phab://phabricator.example.com/D12345/67890", "/queue/demo-queue/change/phab/phabricator.example.com/D12345/67890"],
    [`git://git.example.com/uber/demo/refs%2Fheads%2Fmain/${sha}`, `/queue/demo-queue/change/git/git.example.com/uber/demo/refs%2Fheads%2Fmain/${sha}`],
  ])("preserves authority and path from %s", (uri, href) => {
    const reference = parseChangeUri(uri);
    expect(reference).not.toBeNull();
    expect(changeHref("demo-queue", reference!, true)).toBe(href);
    expect(parseChangePath(href.split("/").slice(4).map(decodeURIComponent))?.uri).toBe(uri);
  });

  it("distinguishes logical review identity from its submitted version", () => {
    const logical = parseChangePath(["github", "github.com", "uber", "submitqueue", "pull", "123"]);
    expect(logical?.uri).toBeNull();
    expect(logical?.version).toBeNull();
    expect(parseChangeUri(`github://github.com/uber/submitqueue/pull/123/${sha}`)?.reviewPath).toBe(logical?.reviewPath);
  });

  it.each([
    ["phab", "other.example", "D01", "2"],
    ["github", "github.com", "uber", "..", "pull", "1", sha],
    ["github", "GitHub.com", "uber", "repo", "pull", "1", sha],
    ["github", "github.com", "uber", "repo", "pull", "1", "abc"],
  ])("rejects malformed or noncanonical route %j", (...path) => {
    expect(parseChangePath(path)).toBeNull();
  });

  it.each(["bad%zz", "%FF", "%75ber"])("rejects malformed or noncanonical URI segment %s", (segment) => {
    expect(parseChangeUri(`github://github.com/${segment}/submitqueue/pull/123/${sha}`)).toBeNull();
  });

  it.each([
    [`github://github.com/uber/submitqueue/pull/123/${sha}`, "?sq-fake=build-fail&attempt=2", "/queue/demo-queue/change/github/github.com/uber/submitqueue/pull/123"],
  ])("hides URI query markers in labels/links without changing the submitted URI: %s", (clean, query, expectedHref) => {
    const raw = `${clean}${query}`;
    const request: RequestSummaryModel = {
      sqid: "42", queue: "demo-queue", changeUris: [raw], receivedAtMs: 1, updatedAtMs: null,
      status: "landed", lastError: null, metadata: {},
    };
    expect(requestChangeLabels([request])[raw]).toBe(clean);
    expect(requestChangeLinks("demo-queue", [request])[raw]).toBe(expectedHref);
    expect(request.changeUris).toEqual([raw]);
  });

  it("does not relabel a URI that is already canonical", () => {
    const uri = `github://github.com/uber/submitqueue/pull/123/${sha}`;
    const request: RequestSummaryModel = {
      sqid: "42", queue: "demo-queue", changeUris: [uri], receivedAtMs: 1, updatedAtMs: null,
      status: "landed", lastError: null, metadata: {},
    };
    expect(requestChangeLabels([request])).toEqual({});
  });

  it("links only supported source reviews on hosts the application permits", () => {
    const reference = parseChangeUri(`github://github.com/uber/submitqueue/pull/123/${sha}`)!;
    expect(sourceReviewHref(reference, ["github.com"])).toBe("https://github.com/uber/submitqueue/pull/123");
    expect(sourceReviewHref(reference, [])).toBeNull();
    expect(sourceReviewHref(reference, ["other.example"])).toBeNull();
    expect(sourceReviewHref({ ...reference, scheme: "git" }, ["github.com"])).toBeNull();
    expect(sourceReviewHref({ ...reference, scheme: "phab" }, ["github.com"])).toBeNull();
  });

  it.each(["https://github.com", "github.com@other.example", "github.com/path", "github.com?next=other", "github.com#fragment"])(
    "rejects an unsafe configured authority %s", host => {
      expect(sourceReviewHref({ scheme: "github", host, repository: "owner/repo", review: "PR #1" }, [host])).toBeNull();
    },
  );

  it.each(["../repo", "owner/..", "owner/repo/extra", "owner/repo?query", "owner\\other/repo"])(
    "does not turn an invalid repository into an outbound path: %s", repository => {
      expect(sourceReviewHref({ scheme: "github", host: "github.com", repository, review: "PR #1" }, ["github.com"])).toBeNull();
    },
  );
});

describe("commit-only Git review identity", () => {
  const prefix = "git://git.example.com/demo/refs%2Fheads%2Ffeature%252Fname/";
  it.each(["", "?", "?sq-files=demo%2F00%2Ffile.txt&attempt=2", "?sq-files=demo%252Ffile.txt"])("round-trips the exact original commit URI and raw query %s through a copied route", query => {
    const raw = prefix + sha + query;
    const reference = parseChangeUri(raw)!;
    expect(reference.reviewUri).toBe(raw);
    const href = changeHref("demo-queue", reference);
    expect(changeHref("demo-queue", reference, true)).toBe(href);
    const copied = new URL(href, "https://example.test");
    expect(copied.search).toBe("");
    const route = parseRoute(copied.pathname.split("/").slice(1));
    expect(route?.kind).toBe("change");
    if (route?.kind !== "change") throw new Error("Expected a change route");
    expect(parseChangePath(route.reference)?.uri).toBe(raw);
    expect(parseChangePath(route.reference)?.reviewUri).toBe(raw);
    expect(parseChangePath(route.reference)?.review).toBe("refs/heads/feature%2Fname");
    const request: RequestSummaryModel = { sqid: "42", queue: "demo-queue", changeUris: [raw], receivedAtMs: 1, updatedAtMs: null, status: "landed", lastError: null, metadata: {} };
    expect(requestChangeLabels([request])).toEqual({});
    expect(requestChangeLinks("demo-queue", [request])[raw]).toBe(href);
  });
  it("does not group another commit, decoration, or differently escaped ref", () => {
    const original = parseChangeUri(prefix + sha)!;
    for (const other of [prefix + "a".repeat(40), prefix + sha + "?sq-files=file.go", prefix.replace("%252F", "%2F") + sha]) {
      expect(parseChangeUri(other)?.reviewUri).not.toBe(original.reviewUri);
    }
    expect(parseChangePath(["git", "git.example.com", "demo", "refs/heads/feature%2Fname"])).toBeNull();
  });
});
