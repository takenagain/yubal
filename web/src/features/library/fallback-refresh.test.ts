import { describe, expect, test } from "bun:test";
import {
  LIBRARY_FALLBACK_REFRESH_INTERVAL_MS,
  scheduleLibraryFallbackRefresh,
} from "./fallback-refresh";

describe("scheduleLibraryFallbackRefresh", () => {
  test("uses a five-minute safety interval instead of a 15-second library loop", () => {
    let scheduled: (() => void) | undefined;
    let scheduledAfter: number | undefined;
    let refreshes = 0;
    let cleared: unknown;
    const scheduler = {
      setInterval(callback: () => void, milliseconds: number) {
        scheduled = callback;
        scheduledAfter = milliseconds;
        return "library-fallback";
      },
      clearInterval(handle: unknown) {
        cleared = handle;
      },
    };

    const stop = scheduleLibraryFallbackRefresh(() => {
      refreshes += 1;
    }, scheduler);

    expect(LIBRARY_FALLBACK_REFRESH_INTERVAL_MS).toBe(5 * 60_000);
    expect(scheduledAfter).toBe(5 * 60_000);
    expect(scheduledAfter).not.toBe(15_000);
    expect(refreshes).toBe(0);

    scheduled?.();
    expect(refreshes).toBe(1);

    stop();
    expect(cleared).toBe("library-fallback");
  });
});
