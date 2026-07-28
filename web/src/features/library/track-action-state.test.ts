import { describe, expect, test } from "bun:test";
import {
  initialTrackActionState,
  pendingTrackVideoIds,
  reduceTrackActions,
} from "./track-action-state";

describe("track action lifecycle", () => {
  test("stays busy from POST through pre-SSE, then refetches on terminal state", () => {
    let state = reduceTrackActions(initialTrackActionState, {
      type: "started",
      videoId: "video-1",
    });
    expect([...pendingTrackVideoIds(state)]).toEqual(["video-1"]);

    state = reduceTrackActions(state, {
      type: "accepted",
      videoId: "video-1",
      jobId: "job-1",
    });
    expect([...pendingTrackVideoIds(state)]).toEqual(["video-1"]);
    expect(state.trackRefreshVersion).toBe(1);

    state = reduceTrackActions(state, { type: "jobs_changed", jobs: [] });
    expect([...pendingTrackVideoIds(state)]).toEqual(["video-1"]);

    state = reduceTrackActions(state, {
      type: "jobs_changed",
      jobs: [{ id: "job-1", status: "downloading" }],
    });
    expect([...pendingTrackVideoIds(state)]).toEqual(["video-1"]);

    state = reduceTrackActions(state, {
      type: "jobs_changed",
      jobs: [{ id: "job-1", status: "completed" }],
    });
    expect([...pendingTrackVideoIds(state)]).toEqual([]);
    expect(state.trackRefreshVersion).toBe(2);
  });

  test("reconciles a previously observed job that disappears from SSE", () => {
    let state = reduceTrackActions(initialTrackActionState, {
      type: "started",
      videoId: "video-1",
    });
    state = reduceTrackActions(state, {
      type: "accepted",
      videoId: "video-1",
      jobId: "job-1",
    });
    state = reduceTrackActions(state, {
      type: "jobs_changed",
      jobs: [{ id: "job-1", status: "pending" }],
    });
    state = reduceTrackActions(state, { type: "jobs_changed", jobs: [] });

    expect([...pendingTrackVideoIds(state)]).toEqual([]);
    expect(state.trackRefreshVersion).toBe(2);
  });

  test("expires a POST accepted by the server when SSE never observes it", () => {
    let state = reduceTrackActions(initialTrackActionState, {
      type: "started",
      videoId: "video-1",
    });
    state = reduceTrackActions(state, {
      type: "accepted",
      videoId: "video-1",
      jobId: "job-1",
    });
    state = reduceTrackActions(state, {
      type: "reconcile_timeout",
      videoId: "video-1",
      jobId: "job-1",
    });

    expect([...pendingTrackVideoIds(state)]).toEqual([]);
    expect(state.trackRefreshVersion).toBe(2);
  });

  test("does not expire a job already observed as active on SSE", () => {
    let state = reduceTrackActions(initialTrackActionState, {
      type: "started",
      videoId: "video-1",
    });
    state = reduceTrackActions(state, {
      type: "accepted",
      videoId: "video-1",
      jobId: "job-1",
    });
    state = reduceTrackActions(state, {
      type: "jobs_changed",
      jobs: [{ id: "job-1", status: "pending" }],
    });
    state = reduceTrackActions(state, {
      type: "reconcile_timeout",
      videoId: "video-1",
      jobId: "job-1",
    });

    expect([...pendingTrackVideoIds(state)]).toEqual(["video-1"]);
    expect(state.trackRefreshVersion).toBe(1);
  });

  test("reconciles a terminal SSE event that arrives before the POST resolves", () => {
    let state = reduceTrackActions(initialTrackActionState, {
      type: "started",
      videoId: "video-1",
    });

    state = reduceTrackActions(state, {
      type: "jobs_changed",
      jobs: [{ id: "job-1", status: "completed" }],
    });
    expect([...pendingTrackVideoIds(state)]).toEqual(["video-1"]);

    state = reduceTrackActions(state, {
      type: "accepted",
      videoId: "video-1",
      jobId: "job-1",
    });

    expect([...pendingTrackVideoIds(state)]).toEqual([]);
    expect(state.trackRefreshVersion).toBe(2);
  });
});
