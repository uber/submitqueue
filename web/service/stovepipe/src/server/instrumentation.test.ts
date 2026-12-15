import { SpanStatusCode, type Meter, type Tracer } from "@opentelemetry/api";
import { createStovepipeWeb } from "@submitqueue/web-stovepipe/server";
import { describe, expect, it, vi } from "vitest";
import { instrumentStovepipeWeb } from "./instrumentation";

function createHostFixture() {
  const list = vi.fn().mockResolvedValue({ requests: [], nextPageToken: "" });
  const listOpenIssues = vi.fn().mockResolvedValue({ issues: [], nextPageToken: "" });
  const listProjects = vi.fn().mockResolvedValue({ projects: [], nextPageToken: "" });
  const listBrokenProjects = vi.fn().mockResolvedValue({ projects: [], nextPageToken: "" });
  const listProjectHistory = vi.fn().mockResolvedValue({ entries: [], nextPageToken: "" });
  const listIssueHistory = vi.fn().mockResolvedValue({ events: [], nextPageToken: "" });
  const getRequestHistoryByID = vi.fn().mockRejectedValue(new Error("private failure"));
  const getProjectStatusByID = vi.fn().mockRejectedValue(new Error("private failure"));
  const getIssuesByRequestID = vi.fn().mockRejectedValue(new Error("private failure"));
  const listRequestProjectsByIssue = vi.fn().mockRejectedValue(new Error("private failure"));
  const listRequestIssuesByProject = vi.fn().mockRejectedValue(new Error("private failure"));
  const listFixAttemptsByRequestID = vi.fn();
  const web = createStovepipeWeb({ queues: [{ name: "demo" }], service: { list, listOpenIssues, listProjects, listBrokenProjects, listProjectHistory, listIssueHistory, getRequestHistoryByID, getProjectStatusByID, getIssuesByRequestID, listRequestProjectsByIssue, listRequestIssuesByProject, listFixAttemptsByRequestID } });
  const record = vi.fn();
  const add = vi.fn();
  const span = { setAttribute: vi.fn(), setStatus: vi.fn(), recordException: vi.fn(), end: vi.fn() };
  const createHistogram = vi.fn(() => ({ record }));
  const createCounter = vi.fn(() => ({ add }));
  const host = instrumentStovepipeWeb(web,
    { createHistogram, createCounter } as unknown as Meter,
    { startSpan: () => span } as unknown as Tracer);
  return { host, list, listOpenIssues, listProjects, listBrokenProjects, listProjectHistory, listIssueHistory,
    getRequestHistoryByID, getProjectStatusByID, listFixAttemptsByRequestID, web, record, add, span, createHistogram, createCounter };
}

describe("Stovepipe host instrumentation", () => {
  it.each([false, true])("records the broken-project page outcome (failed=%s)", async failed => {
    const fixture = createHostFixture();
    if (failed) fixture.listBrokenProjects.mockRejectedValue(new Error("private storage details"));
    const result = await fixture.host.handle({ path: "/demo", search: new URLSearchParams({ view: "broken-projects" }) });
    expect(result).toMatchObject({ kind: "render", model: { kind: "broken-projects", brokenProjects: { ok: !failed } } });
    expect(fixture.add).toHaveBeenCalledWith(1, { outcome: failed ? "error" : "render" });
    expect(JSON.stringify(result)).not.toContain("private storage details");
  });
  it("records a failed open-issues section as a failed page load", async () => {
    const fixture = createHostFixture();
    fixture.listOpenIssues.mockRejectedValue(new Error("private issue failure"));
    const result = await fixture.host.handle({ path: "/demo", search: new URLSearchParams({ view: "issues" }) });
    expect(result).toMatchObject({ kind: "render", model: { kind: "issues", issues: { ok: false } } });
    expect(fixture.add).toHaveBeenCalledWith(1, { outcome: "error" });
    expect(fixture.span.setStatus).toHaveBeenCalledWith({ code: SpanStatusCode.ERROR });
  });
  it("records a failed fix-attempts section independently of the other request reads", async () => {
    const fixture = createHostFixture();
    const identity = { queue: "demo", requestId: "1" };
    fixture.getRequestHistoryByID.mockResolvedValue({ requestSummary: {
      ...identity, changeUri: "git://demo/1", stateUpdatedAtMs: 1n, acceptedAtMs: 1n, requestState: "failed",
    }, events: [] });
    fixture.getProjectStatusByID.mockResolvedValue({
      ...identity, updatedAtMs: 1n, repositoryResult: { case: undefined }, projects: [], nextPageToken: "",
    });
    fixture.listFixAttemptsByRequestID.mockRejectedValue(new Error("private fix failure"));

    const result = await fixture.host.handle({ path: "/demo/request/1", search: new URLSearchParams({ view: "fix-attempts" }) });
    expect(result).toMatchObject({ kind: "render", model: {
      kind: "request", history: { ok: true }, projectStatus: { ok: true }, fixAttempts: { ok: false },
    } });
    expect(fixture.add).toHaveBeenCalledWith(1, { outcome: "error" });
    expect(fixture.span.setStatus).toHaveBeenCalledWith({ code: SpanStatusCode.ERROR });
  });
  it("records successful page loads under the existing metric names", async () => {
    const fixture = createHostFixture();
    const result = await fixture.host.handle({ path: "/demo", search: new URLSearchParams() });
    expect(result).toMatchObject({ kind: "render", model: { requests: { ok: true } } });
    expect(fixture.createHistogram).toHaveBeenCalledWith("stovepipe.web.page_load_duration", expect.objectContaining({ unit: "ms" }));
    expect(fixture.createCounter).toHaveBeenCalledWith("stovepipe.web.page_loads");
    expect(fixture.record).toHaveBeenCalledWith(expect.any(Number), { outcome: "render" });
    expect(fixture.add).toHaveBeenCalledWith(1, { outcome: "render" });
    expect(fixture.span.end).toHaveBeenCalledOnce();
  });

  it.each(["/demo", "/demo/request/1"])("marks handled section failures at %s as errors", async path => {
    const fixture = createHostFixture();
    fixture.list.mockRejectedValue(new Error("private failure"));
    const result = await fixture.host.handle({ path, search: new URLSearchParams() });
    expect(result.kind).toBe("render");
    expect(fixture.span.setStatus).toHaveBeenCalledWith({ code: SpanStatusCode.ERROR });
    expect(fixture.record).toHaveBeenCalledWith(expect.any(Number), { outcome: "error" });
    expect(JSON.stringify(result)).not.toContain("private failure");
  });

  it("does not repeat a load or replace its result when metrics fail", async () => {
    const fixture = createHostFixture();
    fixture.record.mockImplementation(() => { throw new Error("metrics unavailable"); });
    fixture.add.mockImplementation(() => { throw new Error("metrics unavailable"); });
    const result = await fixture.host.handle({ path: "/demo", search: new URLSearchParams() });
    expect(result.kind).toBe("render");
    expect(fixture.list).toHaveBeenCalledOnce();
    expect(fixture.span.end).toHaveBeenCalledOnce();
  });

  it("preserves unexpected failures even when recording fails", async () => {
    const fixture = createHostFixture();
    const error = new Error("business failure");
    const handle = vi.spyOn(fixture.web, "handle").mockRejectedValue(error);
    fixture.span.recordException.mockImplementation(() => { throw new Error("tracing unavailable"); });
    await expect(fixture.host.handle({ path: "/demo", search: new URLSearchParams() })).rejects.toBe(error);
    expect(handle).toHaveBeenCalledOnce();
    expect(fixture.record).toHaveBeenCalledWith(expect.any(Number), { outcome: "exception" });
  });
});

it.each(["", "test"])("records a failed issue-history section as a failed page load (%s)", async task => {
  const fixture = createHostFixture();
  fixture.listIssueHistory.mockRejectedValue(new Error("private history failure"));
  const result = await fixture.host.handle({ path: "/demo", search: new URLSearchParams({ view: "issue-history", task, unit: "" }) });
  expect(result).toMatchObject({ kind: "render", model: { kind: task ? "issue-history" : "queue-issue-history", issueHistory: { ok: false } } });
  expect(fixture.add).toHaveBeenCalledWith(1, { outcome: "error" });
  expect(fixture.span.setStatus).toHaveBeenCalledWith({ code: SpanStatusCode.ERROR });
  expect(JSON.stringify(result)).not.toContain("private history failure");
});

it.each(["", "p"])("records a failed project-history section as a failed page load (%s)", async project => {
  const fixture = createHostFixture();
  fixture.listProjectHistory.mockRejectedValue(new Error("private history failure"));
  const result = await fixture.host.handle({ path: "/demo", search: new URLSearchParams({ view: "project-history", project }) });
  expect(result).toMatchObject({ kind: "render", model: { kind: project ? "project-history" : "queue-project-history", projectHistory: { ok: false } } });
  expect(fixture.add).toHaveBeenCalledWith(1, { outcome: "error" });
});

it("records a failed tracked-project listing as a failed page load", async () => {
  const fixture = createHostFixture();
  fixture.listProjects.mockRejectedValue(new Error("private details"));
  const result = await fixture.host.handle({ path: "/demo", search: new URLSearchParams({ view: "projects" }) });
  expect(result).toMatchObject({ kind: "render", model: { kind: "projects", projects: { ok: false } } });
  expect(fixture.add).toHaveBeenCalledWith(1, { outcome: "error" });
});
