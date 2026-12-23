import { create, fromJson, toJson } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import {
  ListRequestSchema,
  SubmitQueueGateway,
} from "./gen/api/submitqueue/gateway/proto/gateway_pb.js";
import {
  FixAttemptSchema,
  GetNearestGreenChangeRequestSchema,
  GetNearestGreenChangeResponseSchema,
  Stovepipe,
} from "./gen/api/stovepipe/proto/stovepipe_pb.js";

describe("generated gateway API", () => {
  it("constructs list requests without losing int64 values", () => {
    const request = create(ListRequestSchema, {
      queue: "demo-queue",
      receivedLowerBound: { case: "receivedAtOrAfterMs", value: 1_700_000_000_000n },
      receivedUpperBound: { case: "receivedBeforeMs", value: 1_700_086_400_000n },
      pageSize: 50,
    });

    expect(request.queue).toBe("demo-queue");
    expect(request.receivedLowerBound).toEqual({ case: "receivedAtOrAfterMs", value: 1_700_000_000_000n });
    expect(request.receivedUpperBound).toEqual({ case: "receivedBeforeMs", value: 1_700_086_400_000n });
    expect(create(ListRequestSchema, { queue: "demo-queue", pageToken: "token" }).receivedLowerBound.case).toBeUndefined();
    expect(SubmitQueueGateway.methods.some((method) => method.localName === "list")).toBe(true);
  });
});

describe("fix attempt milestone compatibility", () => {
  it.each([
    {},
    { submittedAtMs: "0", reportRecordedAtMs: "0", availableAtMs: "0" },
    { submittedAtMs: "9007199254740993", reportRecordedAtMs: "12", availableAtMs: "13" },
    { availableAtMs: "9007199254740993" },
  ])("preserves independent milestone presence in JSON: %j", milestones => {
    const attempt = fromJson(FixAttemptSchema, milestones);
    expect(toJson(FixAttemptSchema, attempt)).toEqual(milestones);
  });
});

describe("generated nearest-green API", () => {
  it("uses the same opaque change URI field for the selector and the match", () => {
    expect(Stovepipe.method.getNearestGreenChange.name).toBe("GetNearestGreenChange");
    expect(toJson(GetNearestGreenChangeRequestSchema, create(GetNearestGreenChangeRequestSchema, {
      queue: "main",
      changeUri: "revision://repo/main/1001",
      project: "payments",
    }))).toEqual({ queue: "main", changeUri: "revision://repo/main/1001", project: "payments" });
    const match = { match: { changeUri: "revision://repo/main/1002", requestId: "42" } };
    expect(toJson(GetNearestGreenChangeResponseSchema, fromJson(GetNearestGreenChangeResponseSchema, match))).toEqual(match);
  });

  it("distinguishes no match from a match", () => {
    expect(fromJson(GetNearestGreenChangeResponseSchema, {}).result.case).toBeUndefined();
    expect(toJson(GetNearestGreenChangeResponseSchema, create(GetNearestGreenChangeResponseSchema))).toEqual({});
  });
});
