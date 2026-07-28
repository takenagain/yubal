export const LIBRARY_FALLBACK_REFRESH_INTERVAL_MS = 5 * 60_000;

export interface IntervalScheduler {
  setInterval(callback: () => void, milliseconds: number): unknown;
  clearInterval(handle: unknown): void;
}

const browserScheduler: IntervalScheduler = {
  setInterval: (callback, milliseconds) =>
    window.setInterval(callback, milliseconds),
  clearInterval: (handle) => {
    if (typeof handle === "number") window.clearInterval(handle);
  },
};

export function scheduleLibraryFallbackRefresh(
  refresh: () => void,
  scheduler: IntervalScheduler = browserScheduler,
): () => void {
  const interval = scheduler.setInterval(
    refresh,
    LIBRARY_FALLBACK_REFRESH_INTERVAL_MS,
  );
  return () => scheduler.clearInterval(interval);
}
