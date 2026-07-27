import { describe, expect, test } from "bun:test";
import type { Job } from "@/api/jobs";
import type { LogEntry } from "@/api/logs";
import {
  selectActivityEntries,
  selectCurrentActivity,
  selectCurrentBatch,
  sessionLogs,
  summarizeBatch,
  toFifoOrder,
} from "./status-selectors";

function job(
  id: string,
  status: Job["status"],
  createdAt: string,
  overrides: Partial<Job> = {},
): Job {
  return {
    id,
    url: `https://music.youtube.com/playlist?list=${id}`,
    audio_format: "opus",
    max_items: null,
    no_cache: false,
    subscription_id: null,
    source: "manual",
    status,
    progress: 0,
    content_info: null,
    download_stats: null,
    created_at: createdAt,
    started_at: null,
    completed_at: null,
    mode: "download",
    track_video_id: null,
    replace_existing: false,
    ...overrides,
  } as unknown as Job;
}

function log(overrides: Partial<LogEntry>): LogEntry {
  return {
    entry_type: "default",
    timestamp: "12:00:00",
    level: "INFO",
    message: "",
    phase: null,
    phase_num: null,
    event_type: null,
    current: null,
    total: null,
    status: null,
    stats: null,
    file_path: null,
    file_type: null,
    track_title: null,
    track_artist: null,
    header: null,
    ...overrides,
  };
}

describe("FIFO and current batch selection", () => {
  test("converts the JobsProvider newest-first view to FIFO order", () => {
    const newestFirst = [
      job("newest", "pending", "2026-07-27T00:00:20.000Z"),
      job("middle", "pending", "2026-07-27T00:00:10.000Z"),
      job("oldest", "completed", "2026-07-27T00:00:00.000Z"),
    ];

    expect(toFifoOrder(newestFirst).map((item) => item.id)).toEqual([
      "oldest",
      "middle",
      "newest",
    ]);
    expect(newestFirst.map((item) => item.id)).toEqual([
      "newest",
      "middle",
      "oldest",
    ]);
  });

  test("includes a predecessor exactly thirty seconds before the active anchor", () => {
    const fifo = [
      job("boundary", "completed", "2026-07-27T00:00:00.000Z"),
      job("active", "downloading", "2026-07-27T00:00:30.000Z"),
    ];

    expect(selectCurrentBatch(fifo).map((item) => item.id)).toEqual([
      "boundary",
      "active",
    ]);
  });

  test("excludes history more than thirty seconds before the active anchor", () => {
    const fifo = [
      job("history", "completed", "2026-07-27T00:00:00.000Z"),
      job("active", "downloading", "2026-07-27T00:00:30.001Z"),
      job("queued", "pending", "2026-07-27T00:00:31.000Z"),
    ];

    expect(selectCurrentBatch(fifo).map((item) => item.id)).toEqual([
      "active",
      "queued",
    ]);
  });

  test("anchors an all-finished view on the newest contiguous batch", () => {
    const fifo = [
      job("old-a", "completed", "2026-07-27T00:00:00.000Z"),
      job("old-b", "failed", "2026-07-27T00:00:05.000Z"),
      job("recent-a", "completed", "2026-07-27T00:01:00.000Z"),
      job("recent-b", "cancelled", "2026-07-27T00:01:30.000Z"),
    ];

    expect(selectCurrentBatch(fifo).map((item) => item.id)).toEqual([
      "recent-a",
      "recent-b",
    ]);
  });
});

describe("batch summary", () => {
  test("counts states, caps, progress, current job, and the next three jobs", () => {
    const fifo = [
      job("done", "completed", "2026-07-27T00:00:00.000Z", {
        progress: 12,
      }),
      job("failed", "failed", "2026-07-27T00:00:05.000Z", {
        max_items: 500,
      }),
      job("cancelled", "cancelled", "2026-07-27T00:00:10.000Z"),
      job("current", "downloading", "2026-07-27T00:00:15.000Z", {
        max_items: 500,
        progress: 40,
      }),
      job("pending-1", "pending", "2026-07-27T00:00:20.000Z"),
      job("pending-2", "pending", "2026-07-27T00:00:25.000Z", {
        max_items: 100,
      }),
      job("pending-3", "pending", "2026-07-27T00:00:30.000Z"),
      job("pending-4", "pending", "2026-07-27T00:00:35.000Z", {
        max_items: 500,
      }),
      job("pending-5", "pending", "2026-07-27T00:00:40.000Z"),
    ];

    const summary = summarizeBatch(fifo);

    expect(summary).toMatchObject({
      total: 9,
      completed: 1,
      active: 1,
      pending: 5,
      failed: 1,
      cancelled: 1,
      capped: 4,
      processed: 3,
    });
    expect(summary.overallProgress).toBeCloseTo(37.777777, 5);
    expect(summary.currentJob?.id).toBe("current");
    expect(summary.nextJobs.map((item) => item.id)).toEqual([
      "pending-1",
      "pending-2",
      "pending-3",
    ]);
  });
});

describe("session log selectors", () => {
  test("keeps only entries from the latest playlist header onward", () => {
    const entries = [
      log({ entry_type: "status", message: "old result", status: "success" }),
      log({ entry_type: "header", message: "Old playlist" }),
      log({ entry_type: "phase", message: "Old phase", phase: "downloading" }),
      log({ entry_type: "header", message: "Current playlist" }),
      log({
        entry_type: "phase",
        message: "Extracting current playlist",
        phase: "extracting",
      }),
    ];

    expect(sessionLogs(entries).map((entry) => entry.message)).toEqual([
      "Current playlist",
      "Extracting current playlist",
    ]);
  });

  test("selects the latest current-track progress within the session", () => {
    const entries = [
      log({ entry_type: "header", message: "Current playlist" }),
      log({
        entry_type: "phase",
        message: "Downloading tracks",
        phase: "downloading",
      }),
      log({
        entry_type: "progress",
        event_type: "track_download",
        message: "Artist — First",
        current: 2,
        total: 10,
      }),
      log({
        entry_type: "progress",
        event_type: "track_download",
        message: "Artist — Current",
        current: 3,
        total: 10,
      }),
    ];

    expect(selectCurrentActivity(entries)).toEqual({
      phase: "downloading",
      currentItem: "Artist — Current",
      current: 3,
      total: 10,
    });
  });

  test("falls back to the latest phase message before track progress exists", () => {
    const entries = [
      log({ entry_type: "header", message: "Current playlist" }),
      log({
        entry_type: "phase",
        message: "Extracting metadata",
        phase: "extracting",
      }),
    ];

    expect(selectCurrentActivity(entries)).toEqual({
      phase: "extracting",
      currentItem: "Extracting metadata",
      current: null,
      total: null,
    });
  });

  test("keeps structured activity and warning/error entries only", () => {
    const entries = [
      log({ entry_type: "default", message: "routine debug" }),
      log({ entry_type: "header", message: "Playlist" }),
      log({
        entry_type: "phase",
        message: "Downloading",
        phase: "downloading",
      }),
      log({
        entry_type: "progress",
        event_type: "track_download",
        message: "Track 1",
      }),
      log({
        entry_type: "status",
        status: "success",
        message: "Saved Track 1",
      }),
      log({ entry_type: "stats", message: "Downloads complete" }),
      log({ entry_type: "file", file_type: "audio", message: "Audio saved" }),
      log({
        entry_type: "default",
        level: "WARNING",
        message: "Retrying request",
      }),
      log({
        entry_type: "default",
        level: "ERROR",
        message: "Sanitized failure",
      }),
    ];

    expect(
      selectActivityEntries(entries).map((entry) => entry.message),
    ).toEqual([
      "Playlist",
      "Downloading",
      "Track 1",
      "Saved Track 1",
      "Downloads complete",
      "Audio saved",
      "Retrying request",
      "Sanitized failure",
    ]);
  });

  test("keeps activity only from the latest playlist session", () => {
    const entries = [
      log({ entry_type: "header", message: "Previous playlist" }),
      log({
        entry_type: "status",
        status: "success",
        message: "Previous track",
      }),
      log({
        entry_type: "default",
        level: "WARNING",
        message: "Previous warning",
      }),
      log({ entry_type: "header", message: "Current playlist" }),
      log({
        entry_type: "status",
        status: "success",
        message: "Current track",
      }),
    ];

    expect(
      selectActivityEntries(entries).map((entry) => entry.message),
    ).toEqual(["Current playlist", "Current track"]);
  });
});
