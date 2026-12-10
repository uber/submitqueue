import type { NextConfig } from "next";
import path from "node:path";

const workspaceRoot = path.join(import.meta.dirname, "../../..");

const nextConfig: NextConfig = {
  experimental: {
    authInterrupts: true,
  },
  // Pages already wait for their data, so resolve titles before streaming rather
  // than leaving the document untitled until streamed metadata arrives.
  htmlLimitedBots: /.*/,
  output: "standalone",
  outputFileTracingRoot: workspaceRoot,
  outputFileTracingExcludes: {
    "*": ["**/node_modules/**"],
  },
  turbopack: { root: workspaceRoot },
  transpilePackages: ["@submitqueue/web-platform", "@submitqueue/web-service-shared", "@submitqueue/api", "@submitqueue/web-submitqueue"],
};

export default nextConfig;
