import type { NextConfig } from "next";
import path from "node:path";

const nextConfig: NextConfig = {
  experimental: {
    authInterrupts: true,
  },
  // Pages already wait for their data, so resolve titles before streaming rather
  // than leaving the document untitled until streamed metadata arrives.
  htmlLimitedBots: /.*/,
  output: "standalone",
  outputFileTracingRoot: path.join(import.meta.dirname, "../.."),
  outputFileTracingExcludes: {
    "*": ["**/node_modules/**"],
  },
  transpilePackages: ["@submitqueue/web-platform", "@submitqueue/web-service-shared", "@submitqueue/api", "@submitqueue/web-submitqueue"],
};

export default async function getNextConfig(): Promise<NextConfig> {
  if (process.env.SUBMITQUEUE_RSPACK_BUILD !== "1") {
    return nextConfig;
  }

  const { default: withRspack } = await import("next-rspack");
  const rspackConfig: NextConfig = {
    ...nextConfig,
    webpack(config) {
      // Keep Next's loaders on the sandbox path so Node loads the native binding once.
      config.resolveLoader = { ...config.resolveLoader, symlinks: false };
      return config;
    },
  };
  return withRspack(rspackConfig);
}
