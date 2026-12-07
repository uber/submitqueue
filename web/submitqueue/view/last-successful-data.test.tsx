import { renderHook } from "../../platform/test/rtl.js";
import { describe, expect, it } from "vitest";
import type { LoadResult } from "../entity/index.js";
import { useLastSuccessfulData } from "./last-successful-data.js";

const loaded: LoadResult<string> = { ok: true, data: "snapshot" };
const transient: LoadResult<string> = { ok: false, error: { kind: "transient", title: "Unavailable", message: "Try again", retryable: true } };
const permanent: LoadResult<string> = { ok: false, error: { kind: "internal", title: "Failed", message: "Contact support", retryable: false } };

describe("useLastSuccessfulData", () => {
  it("keeps the last data through retryable failures and clears it on a permanent one", () => {
    const { result, rerender } = renderHook(({ value }: { value: LoadResult<string> }) => useLastSuccessfulData(value), {
      initialProps: { value: loaded as LoadResult<string> },
    });
    expect(result.current.data).toBe("snapshot");
    rerender({ value: transient });
    expect(result.current.data).toBe("snapshot");
    rerender({ value: { ...transient } });
    expect(result.current.data).toBe("snapshot");
    rerender({ value: permanent });
    expect(result.current.data).toBeUndefined();
    rerender({ value: { ...transient } });
    expect(result.current.data).toBeUndefined();
  });

  it("has nothing to show when the first result fails", () => {
    const { result } = renderHook(() => useLastSuccessfulData(transient));
    expect(result.current.data).toBeUndefined();
  });

  it("renews the read observation only on a successful read", () => {
    const { result, rerender } = renderHook(({ value, readAtMs }: { value: LoadResult<string>; readAtMs: number }) =>
      useLastSuccessfulData(value, readAtMs), { initialProps: { value: loaded as LoadResult<string>, readAtMs: 100 } });
    expect(result.current.readAtMs).toBe(100);
    rerender({ value: transient, readAtMs: 200 });
    expect(result.current).toEqual({ data: "snapshot", readAtMs: 100 });
    rerender({ value: loaded, readAtMs: 300 });
    rerender({ value: transient, readAtMs: 400 });
    expect(result.current.readAtMs).toBe(300);
    rerender({ value: permanent, readAtMs: 500 });
    expect(result.current.readAtMs).toBeNull();
  });
});
