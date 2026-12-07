"use client";

import { useState } from "react";
import type { LoadResult } from "../entity/index.js";

/**
 * Keeps successful data and its read time through retryable failures.
 * Permanent failures clear both; key the caller by resource.
 */
export function useLastSuccessfulData<T>(result: LoadResult<T>, readAtMs: number | null = null) {
  const [snapshot, setSnapshot] = useState<{ result: LoadResult<T>; data: T | undefined; readAtMs: number | null }>(() => ({
    result, data: result.ok ? result.data : undefined, readAtMs: result.ok ? readAtMs : null,
  }));
  if (snapshot.result !== result || (result.ok && snapshot.readAtMs !== readAtMs)) {
    setSnapshot({
      result,
      data: result.ok ? result.data : result.error.retryable ? snapshot.data : undefined,
      readAtMs: result.ok ? readAtMs : result.error.retryable ? snapshot.readAtMs : null,
    });
  }
  return result.ok ? { data: result.data, readAtMs } : result.error.retryable
    ? { data: snapshot.data, readAtMs: snapshot.readAtMs } : { data: undefined, readAtMs: null };
}
