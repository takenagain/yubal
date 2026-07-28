import {
  addSubscription as addSubscriptionApi,
  deleteSubscription as deleteSubscriptionApi,
  getStatus,
  listSubscriptions,
  syncAll as syncAllApi,
  syncSubscription as syncSubscriptionApi,
  updateSubscription as updateSubscriptionApi,
  type SchedulerStatus,
  type Subscription,
} from "@/api/subscriptions";
import { subscriptionListRefreshKey } from "@/features/library/library-model";
import { LatestRequestGate } from "@/features/library/request-gate";
import { useJobs } from "@/features/jobs/jobs-context";
import { showErrorToast, showSuccessToast } from "@/lib/toast";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";

export const SUBSCRIPTION_POLL_INTERVAL_MS = 15_000;

export interface UseSubscriptionsResult {
  subscriptions: Subscription[];
  schedulerStatus: SchedulerStatus | null;
  isLoading: boolean;
  error: string | null;
  addSubscription: (url: string, maxItems?: number) => Promise<boolean>;
  updateSubscription: (
    id: string,
    updates: { enabled?: boolean },
  ) => Promise<void>;
  deleteSubscription: (id: string) => Promise<void>;
  syncSubscription: (id: string) => Promise<void>;
  syncAll: () => Promise<void>;
}

export function useSubscriptions(): UseSubscriptionsResult {
  const { jobs } = useJobs();
  const [subscriptions, setSubscriptions] = useState<Subscription[]>([]);
  const [schedulerStatus, setSchedulerStatus] =
    useState<SchedulerStatus | null>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [pollVersion, setPollVersion] = useState(0);
  const requests = useRef(new LatestRequestGate());
  const jobsRefreshKey = useMemo(
    () => subscriptionListRefreshKey(jobs),
    [jobs],
  );

  const fetchSubscriptions = useCallback(async () => {
    const request = requests.current.begin();
    try {
      const data = await listSubscriptions(request.signal);
      if (!request.isCurrent()) return;
      setSubscriptions(data);
      setError(null);
    } catch (reason) {
      if (!request.isCurrent()) return;
      setError(
        reason instanceof Error ? reason.message : "Could not load playlists",
      );
    } finally {
      if (request.isCurrent()) setIsLoading(false);
    }
  }, []);

  const addSubscription = useCallback(
    async (url: string, maxItems?: number): Promise<boolean> => {
      const result = await addSubscriptionApi(url, maxItems);
      if (!result.success) {
        showErrorToast("Failed to add subscription", result.error);
        return false;
      }
      await fetchSubscriptions();
      return true;
    },
    [fetchSubscriptions],
  );

  const updateSubscription = useCallback(
    async (id: string, updates: { enabled?: boolean }) => {
      const result = await updateSubscriptionApi(id, updates);
      if (!result) {
        showErrorToast("Update failed", "Could not update subscription");
        return;
      }
      await fetchSubscriptions();
    },
    [fetchSubscriptions],
  );

  const deleteSubscription = useCallback(
    async (id: string) => {
      const success = await deleteSubscriptionApi(id);
      if (!success) {
        showErrorToast("Delete failed", "Could not delete subscription");
        return;
      }
      await fetchSubscriptions();
    },
    [fetchSubscriptions],
  );

  const syncSubscription = useCallback(
    async (id: string) => {
      const result = await syncSubscriptionApi(id);
      if (!result.success) {
        showErrorToast("Sync failed", result.error);
        return;
      }
      await fetchSubscriptions();
      showSuccessToast("Sync queued", "Subscription will sync shortly");
    },
    [fetchSubscriptions],
  );

  const syncAll = useCallback(async () => {
    const result = await syncAllApi();
    if (!result.success) {
      showErrorToast("Sync failed", result.error);
      return;
    }
    await fetchSubscriptions();
    showSuccessToast("Sync queued", "All subscriptions will sync shortly");
  }, [fetchSubscriptions]);

  useEffect(() => {
    let mounted = true;

    void getStatus().then((status) => {
      if (mounted) setSchedulerStatus(status);
    });
    return () => {
      mounted = false;
    };
  }, []);

  useEffect(() => {
    const interval = window.setInterval(
      () => setPollVersion((value) => value + 1),
      SUBSCRIPTION_POLL_INTERVAL_MS,
    );
    return () => window.clearInterval(interval);
  }, []);

  useEffect(() => {
    void fetchSubscriptions();
  }, [fetchSubscriptions, jobsRefreshKey, pollVersion]);

  useEffect(() => {
    const gate = requests.current;
    return () => gate.cancel();
  }, []);

  return {
    subscriptions,
    schedulerStatus,
    isLoading,
    error,
    addSubscription,
    updateSubscription,
    deleteSubscription,
    syncSubscription,
    syncAll,
  };
}
