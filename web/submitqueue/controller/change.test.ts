import type { SubmitQueueGateway } from "../extension/gateway/index.js";
import { describe, expect, it, vi } from "vitest";
import { parseChangeUri, parseChangePath } from "../core/change.js";
import { readChangeSubmissions } from "./change.js";

const uri = "github://github.com/uber/submitqueue/pull/123/0123456789abcdef0123456789abcdef01234567";
const request = (sqid: string) => ({ sqid, changeUris: [uri] });
const start = { window: { fromMs: 100, toMs: 200 } };
const listPage = (requests: unknown[], nextPageToken: string) => ({
  requests, nextPageToken, receivedAtOrAfterMs: 100n, receivedBeforeMs: 200n,
});

describe("bounded change history reader", () => {
  it("loads all queue pages and keeps repeated submissions distinct", async () => {
    const list = vi.fn()
      .mockResolvedValueOnce(listPage([request("42")], "next"))
      .mockResolvedValueOnce(listPage([request("38")], ""));
    const client = { list } as unknown as SubmitQueueGateway;
    const reference = parseChangePath(["github", "github.com", "uber", "submitqueue", "pull", "123"])!;
    const result = await readChangeSubmissions(client, "demo-queue", reference, start);
    expect(result.submissions.map(value => value.request.sqid)).toEqual(["42", "38"]);
    expect(result.nextPageToken).toBeNull();
    expect(result.window).toEqual({ fromMs: 100, toMs: 200 });
    expect(list).toHaveBeenNthCalledWith(1, expect.objectContaining({
      pageToken: "",
      receivedLowerBound: { case: "receivedAtOrAfterMs", value: 100n },
      receivedUpperBound: { case: "receivedBeforeMs", value: 200n },
    }));
    expect(list).toHaveBeenLastCalledWith({ queue: "demo-queue", pageSize: 50, pageToken: "next" });
  });

  it("uses exact-URI lookup rather than the receipt window for a pinned version", async () => {
    const getRequestSummaryByChangeURI = vi.fn().mockResolvedValue({ requests: [request("42")] });
    const list = vi.fn();
    const client = { list, getRequestSummaryByChangeURI } as unknown as SubmitQueueGateway;
    const result = await readChangeSubmissions(client, "demo-queue", parseChangeUri(uri)!, start);
    expect(getRequestSummaryByChangeURI).toHaveBeenCalledWith({ queue: "demo-queue", changeUri: uri });
    expect(list).not.toHaveBeenCalled();
    expect(result.window).toBeNull();
  });

  it("finds demo git changes by clean identity while retaining raw file hints in backend data", async () => {
    const uri = "git://git.example.com/demo/refs%2Fheads%2Fmain/0123456789abcdef0123456789abcdef01234567?sq-files=demo%2F00%2Ffile.txt";
    const list = vi.fn().mockResolvedValue(listPage([{ sqid: "42", changeUris: [uri] }], ""));
    const getRequestSummaryByChangeURI = vi.fn();
    const client = { list, getRequestSummaryByChangeURI } as unknown as SubmitQueueGateway;
    const result = await readChangeSubmissions(client, "demo-queue", parseChangeUri(uri)!, start);
    expect(result.submissions[0]?.request.sqid).toBe("42");
    expect(result.submissions[0]?.versionHref).not.toContain("?");
    expect(getRequestSummaryByChangeURI).not.toHaveBeenCalled();
  });

  it.each([true, false])("continues a bounded scan without losing older matches (first page has matches: %s)", async (hasMatches) => {
    const list = vi.fn().mockImplementation(async ({ pageToken }: { pageToken: string }) => {
      const page = pageToken ? Number(pageToken.slice(5)) : 0;
      return listPage(
        page === 10 ? [request("38")] : page === 0 && hasMatches ? [request("42")] : [],
        page < 10 ? `page-${page + 1}` : "",
      );
    });
    const client = { list } as unknown as SubmitQueueGateway;
    const reference = parseChangePath(["github", "github.com", "uber", "submitqueue", "pull", "123"])!;
    const first = await readChangeSubmissions(client, "demo-queue", reference, start);
    expect(first.submissions.map(value => value.request.sqid)).toEqual(hasMatches ? ["42"] : []);
    expect(first.nextPageToken).toBe("page-10");
    expect(list).toHaveBeenCalledTimes(10);
    const second = await readChangeSubmissions(client, "demo-queue", reference, { pageToken: first.nextPageToken! });
    expect(second.submissions.map(value => value.request.sqid)).toEqual(["38"]);
    expect(second.nextPageToken).toBeNull();
    expect(second.window).toEqual({ fromMs: 100, toMs: 200 });
    expect(list).toHaveBeenLastCalledWith({ queue: "demo-queue", pageSize: 50, pageToken: "page-10" });
  });

  it("rejects a token that loops back to the starting page", async () => {
    const client = {
      list: vi.fn().mockResolvedValue(listPage([], "start")),
    } as unknown as SubmitQueueGateway;
    const reference = parseChangePath(["github", "github.com", "uber", "submitqueue", "pull", "123"])!;
    await expect(readChangeSubmissions(client, "demo-queue", reference, { pageToken: "start" }))
      .rejects.toBeInstanceOf(Error);
  });

  it("fails a looping scan instead of presenting duplicate history", async () => {
    const client = {
      list: vi.fn().mockResolvedValue(listPage([request("42")], "repeated")),
    } as unknown as SubmitQueueGateway;
    const reference = parseChangePath(["github", "github.com", "uber", "submitqueue", "pull", "123"])!;
    await expect(readChangeSubmissions(client, "demo-queue", reference, start)).rejects.toBeInstanceOf(Error);
  });

  it("fails a scan whose gateway reports no usable window", async () => {
    const client = {
      list: vi.fn().mockResolvedValue({ requests: [], nextPageToken: "", receivedAtOrAfterMs: 0n, receivedBeforeMs: 0n }),
    } as unknown as SubmitQueueGateway;
    const reference = parseChangePath(["github", "github.com", "uber", "submitqueue", "pull", "123"])!;
    await expect(readChangeSubmissions(client, "demo-queue", reference, start)).rejects.toBeInstanceOf(Error);
  });
});


describe("indexed logical change history", () => {
  const logical = parseChangePath(["github", "github.com", "uber", "submitqueue", "pull", "123"])!;
  const indexedRequest = (sqid: string) => ({ ...request(sqid), queue: "demo-queue" });

  it("finds retained older submissions without scanning unrelated receipts", async () => {
    const list = vi.fn();
    const listReviewRequests = vi.fn().mockResolvedValue({
      requests: [{ ...indexedRequest("recent"), receivedAtMs: 150n }, { ...indexedRequest("older"), receivedAtMs: 1n }],
      nextPageToken: "", indexedOnly: true,
    });
    const result = await readChangeSubmissions({ list, listReviewRequests } as unknown as SubmitQueueGateway, "demo-queue", logical, start);
    expect(result.submissions.map(value => value.request.sqid)).toEqual(["recent", "older"]);
    expect(result.window).toBeNull();
    expect(result.indexedOnly).toBe(true);
    expect(result.nextPageToken).toBeNull();
    expect(list).not.toHaveBeenCalled();
    expect(listReviewRequests).toHaveBeenCalledExactlyOnceWith({
      queue: "demo-queue", reviewUri: "github://github.com/uber/submitqueue/pull/123", changeUri: "", pageSize: 50, pageToken: "",
    });
  });

  it("uses the same scoped method for continuation without receipt-window bounds", async () => {
    const listReviewRequests = vi.fn().mockResolvedValue({ requests: [], nextPageToken: "", indexedOnly: true });
    const result = await readChangeSubmissions({ listReviewRequests } as unknown as SubmitQueueGateway, "demo-queue", logical, { pageToken: "opaque-index-page" });
    expect(result.submissions).toEqual([]);
    expect(result.indexedOnly).toBe(true);
    expect(listReviewRequests).toHaveBeenCalledExactlyOnceWith({
      queue: "demo-queue", reviewUri: "github://github.com/uber/submitqueue/pull/123", changeUri: "", pageSize: 50, pageToken: "opaque-index-page",
    });
  });

  it("uses the original Git Change URI as its review key and exact filter", async () => {
    const gitUri = "git://git.example.com/demo/refs%2Fheads%2Fweb-demo%252Fpercent/" + "a".repeat(40) + "?sq-files=example.go";
    const listReviewRequests = vi.fn().mockResolvedValue({ requests: [{ sqid: "42", queue: "demo-queue", changeUris: [gitUri] }], nextPageToken: "", indexedOnly: true });
    const getRequestSummaryByChangeURI = vi.fn();
    const result = await readChangeSubmissions({ listReviewRequests, getRequestSummaryByChangeURI } as unknown as SubmitQueueGateway, "demo-queue", parseChangeUri(gitUri)!, start);
    expect(result.submissions[0]?.request.sqid).toBe("42");
    expect(listReviewRequests).toHaveBeenCalledWith(expect.objectContaining({ reviewUri: gitUri, changeUri: gitUri }));
    expect(getRequestSummaryByChangeURI).not.toHaveBeenCalled();
  });

  it("never groups another commit or raw decoration in the legacy Git fallback", async () => {
    const prefix = "git://git.example.com/demo/refs%2Fheads%2Fweb-demo%252Fpercent/";
    const raw = prefix + "a".repeat(40) + "?sq-files=demo%2Ffile.go";
    const list = vi.fn().mockResolvedValue(listPage([
      { sqid: "right", changeUris: [raw] },
      { sqid: "other-commit", changeUris: [prefix + "b".repeat(40) + "?sq-files=demo%2Ffile.go"] },
      { sqid: "undecorated", changeUris: [prefix + "a".repeat(40)] },
      { sqid: "other-ref", changeUris: [raw.replace("%252F", "%2F")] },
    ], ""));
    const result = await readChangeSubmissions({ list } as unknown as SubmitQueueGateway, "demo-queue", parseChangeUri(raw)!, start);
    expect(result.submissions.map(item => item.request.sqid)).toEqual(["right"]);
  });

  it("rejects an indexed row for another Git commit instead of presenting ref-wide history", async () => {
    const prefix = "git://git.example.com/demo/refs%2Fheads%2Fmain/";
    const listReviewRequests = vi.fn().mockResolvedValue({ requests: [{ sqid: "wrong", queue: "demo-queue", changeUris: [prefix + "b".repeat(40)] }], nextPageToken: "", indexedOnly: true });
    await expect(readChangeSubmissions({ listReviewRequests } as unknown as SubmitQueueGateway, "demo-queue", parseChangeUri(prefix + "a".repeat(40))!, start)).rejects.toThrow("does not match");
  });

  it("keeps the existing exact GitHub pin lookup even when the index is available", async () => {
    const listReviewRequests = vi.fn();
    const getRequestSummaryByChangeURI = vi.fn().mockResolvedValue({ requests: [request("42")] });
    const result = await readChangeSubmissions({ listReviewRequests, getRequestSummaryByChangeURI } as unknown as SubmitQueueGateway, "demo-queue", parseChangeUri(uri)!, start);
    expect(result.window).toBeNull();
    expect(result.indexedOnly).toBeUndefined();
    expect(listReviewRequests).not.toHaveBeenCalled();
    expect(getRequestSummaryByChangeURI).toHaveBeenCalledWith({ queue: "demo-queue", changeUri: uri });
  });

  it("falls back only for an explicitly unsupported endpoint", async () => {
    const listReviewRequests = vi.fn().mockRejectedValue({ code: 12 });
    const list = vi.fn().mockResolvedValue(listPage([request("42")], ""));
    const result = await readChangeSubmissions({ listReviewRequests, list } as unknown as SubmitQueueGateway, "demo-queue", logical, start);
    expect(result.window).toEqual(start.window);
    expect(result.indexedOnly).toBeUndefined();
    expect(list).toHaveBeenCalledTimes(1);
  });

  it("handles an older transport that throws unsupported synchronously", async () => {
    const listReviewRequests = vi.fn(() => { throw Object.assign(new Error("unsupported"), { code: 12 }); });
    const list = vi.fn().mockResolvedValue(listPage([request("42")], ""));
    const result = await readChangeSubmissions({ listReviewRequests, list } as unknown as SubmitQueueGateway, "demo-queue", logical, start);
    expect(result.submissions[0]?.request.sqid).toBe("42");
    expect(result.window).toEqual(start.window);
  });

  it.each([14, 7, 3])("does not hide an outage, forbidden or invalid index read (code %s) behind a queue scan", async code => {
    const failure = { code };
    const listReviewRequests = vi.fn().mockRejectedValue(failure);
    const list = vi.fn();
    await expect(readChangeSubmissions({ listReviewRequests, list } as unknown as SubmitQueueGateway, "demo-queue", logical, start)).rejects.toBe(failure);
    expect(list).not.toHaveBeenCalled();
  });

  it.each([
    undefined,
    { requests: [], nextPageToken: "", indexedOnly: false },
    { requests: [{ ...indexedRequest("42"), queue: "other" }], nextPageToken: "", indexedOnly: true },
    { requests: [{ ...indexedRequest("42"), changeUris: ["phab://review.example.com/D1/2"] }], nextPageToken: "", indexedOnly: true },
    { requests: [], nextPageToken: "same-page", indexedOnly: true },
  ])("rejects invalid coverage, foreign rows and repeated cursors", async (response) => {
    const list = vi.fn();
    await expect(readChangeSubmissions({ list, listReviewRequests: vi.fn().mockResolvedValue(response) } as unknown as SubmitQueueGateway, "demo-queue", logical, { pageToken: "same-page" })).rejects.toBeInstanceOf(Error);
    expect(list).not.toHaveBeenCalled();
  });
});
