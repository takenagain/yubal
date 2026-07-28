import { describe, expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import type { DashboardStatus } from "@/api/dashboard";
import { StatusPanelView } from "./status-panel";

const status: DashboardStatus = {
  batch: {
    job_ids: ["done", "active", "next", "failed"],
    total: 4,
    completed: 1,
    active: 1,
    pending: 1,
    failed: 1,
    cancelled: 0,
    processed: 2,
    capped: 1,
    overall_progress: 55.5,
  },
  current_job: {
    id: "active",
    subscription_id: "subscription-a",
    title: "Night Drive",
    status: "downloading",
    phase: "downloading",
    progress: 42,
    max_items: 500,
  },
  current_track: {
    title: "Midnight City",
    artist: "M83",
    current: 3,
    total: 12,
  },
  next_jobs: [
    {
      id: "next",
      subscription_id: "subscription-b",
      title: "Morning Run",
      status: "pending",
      max_items: null,
    },
  ],
  latest_quality: {
    video_id: "video-a",
    title: "Measured Song",
    artist: "Measured Artist",
    codec: "opus",
    bitrate_kbps: 258.4,
    sample_rate_hz: 48_000,
    channels: 2,
    measured_at: "2026-07-27T09:02:00Z",
  },
  quality_guard: {
    state: "armed",
    threshold_kbps: 150,
    required_streak: 5,
    consecutive_low: 2,
    last_bitrate_kbps: 142.25,
    last_measured_at: "2026-07-27T09:02:00Z",
  },
  cookies: {
    configured: true,
    modified_at: "2026-07-27T06:00:00Z",
    age_seconds: 10_800,
    remaining_low_seconds: 10_800,
    remaining_high_seconds: 32_400,
    refresh_state: "fresh",
  },
};

describe("StatusPanelView", () => {
  test("shows batch, current track, queue, measured quality, guard, and cookie age", () => {
    const html = renderToStaticMarkup(
      <StatusPanelView status={status} isLoading={false} error={null} />,
    );

    for (const expected of [
      "1 queued",
      "1 completed",
      "1 failed",
      "1 active",
      "1 capped",
      "2 of 4 processed",
      "56% batch progress",
      "Night Drive",
      "Midnight City",
      "3 of 12",
      "Morning Run",
      "258 kbps · Opus",
      "Armed",
      "2 of 5 consecutive low measurements",
      "Approximately 3–9 hours remaining",
      "Refresh cookies manually",
    ]) {
      expect(html).toContain(expected);
    }
    expect(html).toContain(
      'aria-label="Cookie refresh placeholder: Approximately 3–9 hours remaining"',
    );
    expect(html).toContain("disabled");
  });

  test("exposes loading, error, and empty states to assistive technology", () => {
    const loading = renderToStaticMarkup(
      <StatusPanelView status={null} isLoading error={null} />,
    );
    const error = renderToStaticMarkup(
      <StatusPanelView
        status={null}
        isLoading={false}
        error="Status is temporarily unavailable"
      />,
    );

    expect(loading).toContain('role="status"');
    expect(loading).toContain("Loading backup status");
    expect(error).toContain('role="alert"');
    expect(error).toContain("Status is temporarily unavailable");
  });
});
