import { create, toJson } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import {
  GetNearestGreenChangeRequestSchema,
  GetNearestGreenChangeResponseSchema,
  Stovepipe,
} from "./gen/api/stovepipe/proto/stovepipe_pb.js";
import {
  ListRequestSchema,
  SubmitQueueGateway,
} from "./gen/api/submitqueue/gateway/proto/gateway_pb.js";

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

describe("generated Stovepipe API", () => {
  it("uses the same opaque change URI field for the selector and the match", () => {
    const { getNearestGreenChange } = Stovepipe.method;
    expect(getNearestGreenChange.name).toBe("GetNearestGreenChange");
    expect(toJson(GetNearestGreenChangeRequestSchema, create(GetNearestGreenChangeRequestSchema, {
      queue: "main",
      changeUri: "revision://repo/main/1001",
      project: "payments",
    }))).toEqual({ queue: "main", changeUri: "revision://repo/main/1001", project: "payments" });
    expect(toJson(GetNearestGreenChangeResponseSchema, create(GetNearestGreenChangeResponseSchema, {
      changeUri: "revision://repo/main/1002",
      requestId: "42",
    }))).toEqual({ changeUri: "revision://repo/main/1002", requestId: "42" });
  });
});
