import { getDashboardStatus, type DashboardStatus } from "@/api/dashboard";
import { useCallback, useEffect, useState } from "react";

export const STATUS_POLL_INTERVAL_MS = 5_000;

export interface PollScheduler {
  setInterval(callback: () => void, milliseconds: number): unknown;
  clearInterval(handle: unknown): void;
}

interface PollListeners<T> {
  onValue: (value: T) => void;
  onError: (reason: unknown) => void;
  scheduler?: PollScheduler;
}

const browserScheduler: PollScheduler = {
  setInterval: (callback, milliseconds) =>
    window.setInterval(callback, milliseconds),
  clearInterval: (handle) => {
    if (typeof handle === "number") window.clearInterval(handle);
  },
};

export function startStatusPolling<T>(
  load: () => Promise<T>,
  { onValue, onError, scheduler = browserScheduler }: PollListeners<T>,
): () => void {
  let stopped = false;
  let inFlight = false;

  const poll = async () => {
    if (stopped || inFlight) return;
    inFlight = true;
    try {
      const value = await load();
      if (!stopped) onValue(value);
    } catch (reason) {
      if (!stopped) onError(reason);
    } finally {
      inFlight = false;
    }
  };

  void poll();
  const interval = scheduler.setInterval(
    () => void poll(),
    STATUS_POLL_INTERVAL_MS,
  );
  return () => {
    stopped = true;
    scheduler.clearInterval(interval);
  };
}

export interface DashboardStatusState {
  status: DashboardStatus | null;
  isLoading: boolean;
  error: string | null;
  refresh: () => Promise<void>;
}

export function useDashboardStatus(): DashboardStatusState {
  const [status, setStatus] = useState<DashboardStatus | null>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    try {
      const next = await getDashboardStatus();
      setStatus(next);
      setError(null);
    } catch (reason) {
      setError(
        reason instanceof Error
          ? reason.message
          : "Status is temporarily unavailable",
      );
    } finally {
      setIsLoading(false);
    }
  }, []);

  useEffect(
    () =>
      startStatusPolling(getDashboardStatus, {
        onValue: (next) => {
          setStatus(next);
          setError(null);
          setIsLoading(false);
        },
        onError: (reason) => {
          setError(
            reason instanceof Error
              ? reason.message
              : "Status is temporarily unavailable",
          );
          setIsLoading(false);
        },
      }),
    [],
  );

  return { status, isLoading, error, refresh };
}
