import { Code, ConnectError } from "@connectrpc/connect";
import { describe, expect, it, vi } from "vitest";
import { createSubmitQueueWeb } from "../module.js";
import { createFakeGatewayReader, gatewayHistoryFixture, gatewayRequestFixture } from "../extension/gateway/mock/index.js";
import { loadQueueStatus } from "./queue-status.js";

const queue = "demo-queue";
const observedAtMs = 1_700_000_000_000;
const snapshot = { queue, rejectLands: false, freezeProcessing: false, observedAtMs: BigInt(observedAtMs) };

describe("queue pause observations", () => {
  it("supports a host whose client predates the optional read", async () => {
    expect(await loadQueueStatus(createFakeGatewayReader(), queue)).toEqual({ kind: "unsupported", queue });
  });

  it.each([
    [false, false],
    [true, false],
    [false, true],
    [true, true],
  ])("preserves reject-new=%s and freeze-processing=%s", async (rejectLands, freezeProcessing) => {
    const gateway = createFakeGatewayReader({ queueStatus: { ...snapshot, rejectLands, freezeProcessing, observedAtMs: String(observedAtMs) } });
    expect(await loadQueueStatus(gateway, queue)).toEqual({ kind: "observed", queue, rejectLands, freezeProcessing, observedAtMs, reason: "" });
  });

  it.each(["", "**Maintenance**\n\nPlease wait for [updates](https://status.example/)."])("preserves the current optional message %j", async reason => {
    const gateway = createFakeGatewayReader({ queueStatus: { ...snapshot, freezeProcessing: true, reason } });
    expect(await loadQueueStatus(gateway, queue)).toEqual({ kind: "observed", ...snapshot, freezeProcessing: true, observedAtMs, reason });
  });

  it.each([
    [Code.Unimplemented, "unsupported"],
    [Code.Unavailable, "unavailable"],
    [Code.PermissionDenied, "unavailable"],
  ] as const)("keeps code %s distinct from a successful running read", async (code, kind) => {
    const cause = new ConnectError("private upstream detail", code);
    const onLog = vi.fn();
    const result = await loadQueueStatus(createFakeGatewayReader({ queueStatusError: cause }), queue, { onLog });
    expect(result).toEqual({ kind, queue });
    expect(JSON.stringify(result)).not.toContain("private upstream detail");
    expect(onLog).toHaveBeenCalledWith("warn", "SubmitQueue gateway call failed", expect.objectContaining({
      operation: "queue-status", queue, error: cause,
    }));
  });

  it.each([
    { name: "a foreign queue", queueStatus: { ...snapshot, queue: "another-queue" } },
    { name: "a missing observation time", queueStatus: { ...snapshot, observedAtMs: 0 } },
    { name: "a nondecimal time", queueStatus: { ...snapshot, observedAtMs: "not-a-time" } },
    { name: "an unsafe integer", queueStatus: { ...snapshot, observedAtMs: BigInt(Number.MAX_SAFE_INTEGER) + 1n } },
    { name: "an invalid int64 adapter", queueStatus: { ...snapshot, observedAtMs: { toString(): string { throw new Error("bad timestamp"); } } } },
    { name: "a non-string message", queueStatus: { ...snapshot, reason: false as unknown as string } },
  ])("does not show $name as running", async ({ queueStatus }) => {
    expect(await loadQueueStatus(createFakeGatewayReader({ queueStatus }), queue)).toEqual({ kind: "unavailable", queue });
  });
});

describe("optional status read isolation", () => {
  it("keeps queue rows usable through a pause-backend failure without changing refresh policy", async () => {
    const gateway = createFakeGatewayReader({ queueStatusError: new ConnectError("pause backend", Code.Unavailable) });
    const web = createSubmitQueueWeb({ gateway });
    const result = await web.handle({ path: `/queue/${queue}`, search: {} });
    expect(result).toMatchObject({
      kind: "render", model: {
        kind: "queue", queueStatus: { kind: "unavailable", queue },
        result: { ok: true, data: { requests: [{ sqid: "demo-queue/1" }] } },
        refresh: { terminal: false, transientFailureCount: 0 },
      },
    });
  });

  it("loads pause status for an active request without discarding a readable summary on history failure", async () => {
    const gateway = createFakeGatewayReader({
      summary: gatewayRequestFixture({ status: "cancelling" }),
      historyError: new ConnectError("history unavailable", Code.Unavailable),
      queueStatus: { ...snapshot, freezeProcessing: true },
    });
    const result = await createSubmitQueueWeb({ gateway }).handle({ path: `/queue/${queue}/request/demo-queue%2F1`, search: {} });
    expect(result).toMatchObject({
      kind: "render", model: {
        kind: "request", queueStatus: { kind: "observed", freezeProcessing: true },
        result: { ok: true, data: { request: { status: "cancelling" }, historyError: { kind: "transient" } } },
      },
    });
  });

  it("does not issue unused pause reads for data-only continuations or terminal requests", async () => {
    const gateway = createFakeGatewayReader({
      summary: gatewayRequestFixture({ status: "landed" }),
      history: [gatewayHistoryFixture({ status: "landed" })],
      queueStatus: snapshot,
    });
    const read = vi.spyOn(gateway, "getQueueStatus");
    const web = createSubmitQueueWeb({ gateway });
    expect((await web.queueRequests({ queue, search: {} })).kind).toBe("ok");
    expect(await web.handle({ path: `/queue/${queue}/request/demo-queue%2F1`, search: {} })).toMatchObject({
      kind: "render", model: { kind: "request", queueStatus: null },
    });
    expect(read).not.toHaveBeenCalled();
  });

  it("does not issue a status read for an unauthorized or unknown queue", async () => {
    const gateway = createFakeGatewayReader({ queueStatus: snapshot });
    const read = vi.spyOn(gateway, "getQueueStatus");
    const denied = createSubmitQueueWeb({ gateway, authorize: () => false });
    expect(await denied.handle({ path: `/queue/${queue}`, search: {} })).toEqual({ kind: "forbidden" });
    expect(await createSubmitQueueWeb({ gateway }).handle({ path: "/queue/unknown", search: {} })).toEqual({ kind: "not-found" });
    expect(read).not.toHaveBeenCalled();
  });
});
