import {
  getSubscriptionOverview,
  listPlaylistTracks,
  queueTrackAction,
  type SubscriptionOverview,
  type TrackItem,
  type TrackPage,
} from "@/api/dashboard";
import type { Job } from "@/api/jobs";
import {
  useCallback,
  useEffect,
  useMemo,
  useReducer,
  useRef,
  useState,
} from "react";
import {
  buildTrackQuery,
  clampTrackPageOffset,
  subscriptionOverviewRefreshKey,
  type TrackAction,
  type TrackFilter,
} from "./library-model";
import { LatestRequestGate } from "./request-gate";
import {
  initialTrackActionState,
  pendingTrackVideoIds,
  reduceTrackActions,
} from "./track-action-state";

export const OVERVIEW_POLL_INTERVAL_MS = 15_000;
export const TRACK_ACTION_SSE_TIMEOUT_MS = 15_000;

export function usePlaylistLibrary(subscriptionId: string, jobs: Job[]) {
  const [loadedOverview, setLoadedOverview] = useState<{
    subscriptionId: string;
    value: SubscriptionOverview;
  } | null>(null);
  const [loadedPage, setLoadedPage] = useState<TrackPage | null>(null);
  const [loadedQueryKey, setLoadedQueryKey] = useState<string | null>(null);
  const [search, setSearch] = useState("");
  const [filter, setFilter] = useState<TrackFilter>("all");
  const [offset, setOffset] = useState(0);
  const [overviewLoading, setOverviewLoading] = useState(true);
  const [tracksLoading, setTracksLoading] = useState(true);
  const [overviewError, setOverviewError] = useState<string | null>(null);
  const [tracksError, setTracksError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [actionNotice, setActionNotice] = useState<string | null>(null);
  const [overviewPollVersion, setOverviewPollVersion] = useState(0);
  const [actionState, dispatchAction] = useReducer(
    reduceTrackActions,
    initialTrackActionState,
  );
  const overviewRequests = useRef(new LatestRequestGate());
  const trackRequests = useRef(new LatestRequestGate());
  const reconciliationTimers = useRef(new Set<number>());
  const overviewJobKey = useMemo(
    () => subscriptionOverviewRefreshKey(jobs, subscriptionId),
    [jobs, subscriptionId],
  );

  useEffect(() => {
    const interval = window.setInterval(
      () => setOverviewPollVersion((value) => value + 1),
      OVERVIEW_POLL_INTERVAL_MS,
    );
    return () => window.clearInterval(interval);
  }, [subscriptionId]);

  useEffect(() => {
    const request = overviewRequests.current.begin();
    queueMicrotask(() => {
      if (request.isCurrent()) {
        setOverviewLoading(true);
        setOverviewError(null);
      }
    });
    getSubscriptionOverview(subscriptionId, request.signal)
      .then((result) => {
        if (!request.isCurrent()) return;
        setLoadedOverview({ subscriptionId, value: result });
        setOverviewError(null);
      })
      .catch((reason: unknown) => {
        if (!request.isCurrent()) return;
        setOverviewError(
          reason instanceof Error
            ? reason.message
            : "Could not load playlist summary",
        );
      })
      .finally(() => {
        if (request.isCurrent()) setOverviewLoading(false);
      });
    return request.cancel;
  }, [
    actionState.trackRefreshVersion,
    overviewJobKey,
    overviewPollVersion,
    subscriptionId,
  ]);

  const query = useMemo(
    () => buildTrackQuery({ search, filter, offset }),
    [filter, offset, search],
  );
  const queryKey = `${subscriptionId}:${JSON.stringify(query)}`;
  const overview =
    loadedOverview?.subscriptionId === subscriptionId
      ? loadedOverview.value
      : null;
  const page = loadedQueryKey === queryKey ? loadedPage : null;

  useEffect(() => {
    const request = trackRequests.current.begin();
    queueMicrotask(() => {
      if (request.isCurrent()) {
        setTracksLoading(true);
        setTracksError(null);
      }
    });
    listPlaylistTracks(subscriptionId, query, request.signal)
      .then((result) => {
        if (!request.isCurrent()) return;
        const nextOffset = clampTrackPageOffset(
          result.total,
          result.offset,
          result.limit,
        );
        if (nextOffset !== offset) {
          setOffset(nextOffset);
          return;
        }
        setLoadedPage(result);
        setLoadedQueryKey(queryKey);
        setTracksError(null);
      })
      .catch((reason: unknown) => {
        if (!request.isCurrent()) return;
        setTracksError(
          reason instanceof Error
            ? reason.message
            : "Could not load playlist tracks",
        );
      })
      .finally(() => {
        if (request.isCurrent()) setTracksLoading(false);
      });
    return request.cancel;
  }, [
    actionState.trackRefreshVersion,
    offset,
    query,
    queryKey,
    subscriptionId,
  ]);

  useEffect(() => {
    let mounted = true;
    queueMicrotask(() => {
      if (mounted) dispatchAction({ type: "jobs_changed", jobs });
    });
    return () => {
      mounted = false;
    };
  }, [jobs]);

  useEffect(() => {
    const timers = reconciliationTimers.current;
    return () => {
      for (const timer of timers) window.clearTimeout(timer);
      timers.clear();
    };
  }, []);

  const busyVideoIds = useMemo(
    () => pendingTrackVideoIds(actionState),
    [actionState],
  );

  const setSearchFilter = useCallback((value: string) => {
    setSearch(value);
    setOffset(0);
  }, []);

  const setTrackFilter = useCallback((value: TrackFilter) => {
    setFilter(value);
    setOffset(0);
  }, []);

  const runTrackAction = useCallback(
    async (track: TrackItem, action: TrackAction) => {
      setActionError(null);
      setActionNotice(null);
      dispatchAction({
        type: "started",
        videoId: track.video_id,
      });

      try {
        const result = await queueTrackAction(
          subscriptionId,
          track.video_id,
          action,
        );
        dispatchAction({
          type: "accepted",
          videoId: track.video_id,
          jobId: result.job_id,
        });
        const timer = window.setTimeout(() => {
          reconciliationTimers.current.delete(timer);
          dispatchAction({
            type: "reconcile_timeout",
            videoId: track.video_id,
            jobId: result.job_id,
          });
        }, TRACK_ACTION_SSE_TIMEOUT_MS);
        reconciliationTimers.current.add(timer);
        setActionNotice(
          result.deduplicated
            ? `${track.title} was already queued.`
            : `${track.title} was queued for ${action}.`,
        );
      } catch (reason) {
        dispatchAction({
          type: "failed",
          videoId: track.video_id,
        });
        setActionError(
          reason instanceof Error
            ? reason.message
            : "Could not queue the track",
        );
      }
    },
    [subscriptionId],
  );

  return {
    overview,
    page,
    search,
    filter,
    offset,
    overviewLoading,
    tracksLoading,
    overviewError,
    tracksError,
    actionError,
    actionNotice,
    busyVideoIds,
    setSearch: setSearchFilter,
    setFilter: setTrackFilter,
    setOffset,
    runTrackAction,
  };
}
