import type { JobStatus } from "@/api/jobs";
import { isActive, isFinished } from "@/lib/job-status";

interface PendingTrackAction {
  jobId: string | null;
  observed: boolean;
}

interface TrackActionJob {
  id: string;
  status: JobStatus;
}

export interface TrackActionState {
  pending: ReadonlyMap<string, PendingTrackAction>;
  latestJobs: readonly TrackActionJob[];
  trackRefreshVersion: number;
}

export const initialTrackActionState: TrackActionState = {
  pending: new Map(),
  latestJobs: [],
  trackRefreshVersion: 0,
};

type TrackActionEvent =
  | { type: "started"; videoId: string }
  | { type: "accepted"; videoId: string; jobId: string }
  | { type: "failed"; videoId: string }
  | {
      type: "jobs_changed";
      jobs: readonly TrackActionJob[];
    }
  | { type: "reconcile_timeout"; videoId: string; jobId: string };

export function reduceTrackActions(
  state: TrackActionState,
  event: TrackActionEvent,
): TrackActionState {
  if (event.type === "started") {
    const pending = new Map(state.pending);
    pending.set(event.videoId, { jobId: null, observed: false });
    return { ...state, pending };
  }

  if (event.type === "accepted") {
    if (!state.pending.has(event.videoId)) return state;
    const pending = new Map(state.pending);
    const job = state.latestJobs.find(
      (candidate) => candidate.id === event.jobId,
    );
    if (job && isFinished(job.status)) {
      pending.delete(event.videoId);
      return {
        ...state,
        pending,
        trackRefreshVersion: state.trackRefreshVersion + 2,
      };
    }
    pending.set(event.videoId, {
      jobId: event.jobId,
      observed: Boolean(job && isActive(job.status)),
    });
    return {
      ...state,
      pending,
      trackRefreshVersion: state.trackRefreshVersion + 1,
    };
  }

  if (event.type === "failed") {
    if (!state.pending.has(event.videoId)) return state;
    const pending = new Map(state.pending);
    pending.delete(event.videoId);
    return { ...state, pending };
  }

  if (event.type === "reconcile_timeout") {
    const action = state.pending.get(event.videoId);
    if (!action || action.jobId !== event.jobId || action.observed) {
      return state;
    }
    const pending = new Map(state.pending);
    pending.delete(event.videoId);
    return {
      ...state,
      pending,
      trackRefreshVersion: state.trackRefreshVersion + 1,
    };
  }

  const pending = new Map(state.pending);
  let changed = false;
  let needsRefresh = false;

  for (const [videoId, action] of state.pending) {
    if (action.jobId === null) continue;
    const job = event.jobs.find((candidate) => candidate.id === action.jobId);

    if (job && isFinished(job.status)) {
      pending.delete(videoId);
      changed = true;
      needsRefresh = true;
    } else if (job && isActive(job.status) && !action.observed) {
      pending.set(videoId, { ...action, observed: true });
      changed = true;
    } else if (!job && action.observed) {
      pending.delete(videoId);
      changed = true;
      needsRefresh = true;
    }
  }

  if (!changed) {
    return event.jobs === state.latestJobs
      ? state
      : { ...state, latestJobs: event.jobs };
  }
  return {
    ...state,
    pending,
    latestJobs: event.jobs,
    trackRefreshVersion: state.trackRefreshVersion + (needsRefresh ? 1 : 0),
  };
}

export function pendingTrackVideoIds(
  state: TrackActionState,
): ReadonlySet<string> {
  return new Set(state.pending.keys());
}
