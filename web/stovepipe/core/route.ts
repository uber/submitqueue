import { decodePathSegment } from "@submitqueue/web-platform/path-segment";
import type { Queue } from "../entity/index.js";
import type { StovepipePaths } from "./paths.js";

export function parseStovepipeRoute(
  path: string,
  paths: StovepipePaths,
  queues: readonly Queue[],
) {
  if (!path.startsWith(`${paths.basePath}/`)) return null;
  let segments: string[];
  try {
    segments = path
      .slice(paths.basePath.length + 1)
      .replace(/\/$/u, "")
      .split("/")
      .map((segment) => decodePathSegment(decodeURIComponent(segment)));
  } catch {
    return null;
  }
  const queue = queues.find((queue) => queue.name === segments[0]);
  if (!queue) return null;
  if (segments.length === 1)
    return { queue, requestId: "" };
  if (
    segments.length !== 3 ||
    segments[1] !== "request" ||
    !segments[2]
  )
    return null;
  return { queue, requestId: segments[2] };
}

export function parseRequestID(segment: string): bigint {
  if (!/^[1-9][0-9]{0,18}$/u.test(segment)) throw new RangeError("Invalid request ID");
  return positiveRequestID(BigInt(segment));
}

export function formatRequestID(id: bigint): string {
  return positiveRequestID(id).toString();
}

function positiveRequestID(id: bigint): bigint {
  if (id <= 0n || id > 9223372036854775807n) throw new RangeError("Request ID is outside the positive int64 range");
  return id;
}
