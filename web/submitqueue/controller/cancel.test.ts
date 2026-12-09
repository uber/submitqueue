import { describe, expect, it, vi } from "vitest";
import { createFakeGatewayReader, gatewayRequestFixture } from "../extension/gateway/mock/index.js";
import { requestCancellation } from "./cancel.js";

const input = { queue: "demo-queue", sqid: "opaque/%/.." };

function gateway(status = "speculating") {
  return {
    ...createFakeGatewayReader({ summary: gatewayRequestFixture({ ...input, status }) }),
    cancel: vi.fn().mockResolvedValue({}),
  };
}

describe("request cancellation", () => {
  it("checks the configured queue and exact scoped summary before sending unchanged IDs and no public reason", async () => {
    const client = gateway();
    const summary = vi.spyOn(client, "getRequestSummaryByID");
    const onLog = vi.fn();
    expect(await requestCancellation(client, input, { onLog })).toEqual({ kind: "requested" });
    expect(summary).toHaveBeenCalledWith(input);
    expect(client.cancel).toHaveBeenCalledExactlyOnceWith({ ...input, reason: "" });
    expect(onLog).toHaveBeenCalledWith("info", expect.any(String), { ...input, outcome: "requested" });
  });

  it.each(["", "x".repeat(236), "é".repeat(118)])("rejects invalid queue length before reading (%s)", async queue => {
    const client = gateway();
    const catalog = vi.spyOn(client, "listQueues");
    expect(await requestCancellation(client, { ...input, queue })).toEqual({ kind: "invalid" });
    expect(catalog).not.toHaveBeenCalled();
    expect(client.cancel).not.toHaveBeenCalled();
  });

  it.each(["", "x".repeat(256)])("rejects invalid request length before reading", async sqid => {
    const client = gateway();
    expect(await requestCancellation(client, { ...input, sqid })).toEqual({ kind: "invalid" });
    expect(client.cancel).not.toHaveBeenCalled();
  });

  it("does not resolve another queue or accept a mismatched summary", async () => {
    const client = gateway();
    const summary = vi.spyOn(client, "getRequestSummaryByID");
    expect(await requestCancellation(client, { ...input, queue: "other" })).toEqual({ kind: "not-found" });
    expect(summary).not.toHaveBeenCalled();
    summary.mockResolvedValueOnce({ request: gatewayRequestFixture({ ...input, queue: "other" }) });
    expect(await requestCancellation(client, input)).toEqual({ kind: "unavailable" });
    summary.mockResolvedValueOnce({ request: gatewayRequestFixture({ ...input, sqid: "another" }) });
    expect(await requestCancellation(client, input)).toEqual({ kind: "unavailable" });
    expect(client.cancel).not.toHaveBeenCalled();
  });

  it.each(["landed", "error", "cancelled", "landing", "future-status", "accepting"])(
    "does not request cancellation for current %s state", async status => {
      const client = gateway(status);
      expect(await requestCancellation(client, input)).toEqual({ kind: "not-active" });
      expect(client.cancel).not.toHaveBeenCalled();
    },
  );

  it("does not mutate when either read fails, or expose raw errors", async () => {
    const client = gateway();
    vi.spyOn(client, "listQueues").mockRejectedValueOnce(new Error("private catalog error"));
    expect(await requestCancellation(client, input)).toEqual({ kind: "unavailable" });
    vi.spyOn(client, "getRequestSummaryByID").mockRejectedValueOnce({ code: 5 });
    expect(await requestCancellation(client, input)).toEqual({ kind: "not-found" });
    expect(client.cancel).not.toHaveBeenCalled();
  });

  it("reports uncertainty without retrying after a cancel failure, even if intent was recorded", async () => {
    const client = gateway();
    client.cancel.mockRejectedValue(new Error("publish failed after intent"));
    expect(await requestCancellation(client, input)).toEqual({ kind: "unconfirmed" });
    expect(client.cancel).toHaveBeenCalledTimes(1);
  });

  it("allows a later explicit retry when intent persisted but publishing failed", async () => {
    const client = gateway();
    let status = "speculating";
    vi.spyOn(client, "getRequestSummaryByID").mockImplementation(async () => ({
      request: gatewayRequestFixture({ ...input, status }),
    }));
    client.cancel.mockImplementationOnce(async () => {
      status = "cancelling";
      throw new Error("publish failed after recording intent");
    });
    expect(await requestCancellation(client, input)).toEqual({ kind: "unconfirmed" });
    expect(client.cancel).toHaveBeenCalledTimes(1);
    expect(await requestCancellation(client, input)).toEqual({ kind: "requested" });
    expect(client.cancel).toHaveBeenCalledTimes(2);
  });
});
