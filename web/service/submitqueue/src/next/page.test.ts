import { describe, expect, it, vi } from "vitest";
import { getDynamicParam } from "next/dist/shared/lib/router/utils/get-dynamic-param";
import { getRouteMatcher } from "next/dist/shared/lib/router/utils/route-matcher";
import { getRouteRegex } from "next/dist/shared/lib/router/utils/route-regex";
import { createSubmitQueueWeb, WebPaths } from "@submitqueue/web-submitqueue/server";
import { createFakeGatewayReader, gatewayRequestFixture } from "@submitqueue/web-submitqueue/extension/gateway/mock";
import { createNextPage } from "./page";

vi.mock("next/server", () => ({ connection: async () => undefined }));
vi.mock("@submitqueue/web-submitqueue", () => ({ SubmitQueueApp: () => null }));
vi.mock("@submitqueue/web-service-shared/navigation", () => ({ NextNavigationProvider: () => null }));

describe("Next App Router request identity", () => {
  it.each(["opaque/%/..", "/..", "a//b", "/a/", "%252F", ".", "..", "~value", "/"])(
    "passes opaque ID %s through the actual framework parameter boundary exactly once", async sqid => {
      const queue = "demo-queue";
      const paths = new WebPaths();
      const url = new URL(paths.request(queue, sqid), "https://example.test");
      const matched = getRouteMatcher(getRouteRegex("/[[...path]]"))(url.pathname);
      expect(matched).not.toBe(false);
      // App Router supplies getDynamicParam.value, not the decoded matcher result, to page components.
      const parameter = getDynamicParam(matched || {}, "path", "oc", null, null);
      const gateway = createFakeGatewayReader({ summary: gatewayRequestFixture({ sqid }) });
      const summary = vi.spyOn(gateway, "getRequestSummaryByID");
      const page = createNextPage({ web: createSubmitQueueWeb({ gateway }) });
      await page.generateMetadata({
        params: Promise.resolve({ path: parameter.value as string[] }),
        searchParams: Promise.resolve({}),
      });
      expect(summary).toHaveBeenCalledWith({ queue, sqid });
    },
  );
});
