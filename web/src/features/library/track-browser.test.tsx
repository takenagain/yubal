import { describe, expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import type { Job } from "@/api/jobs";
import type { TrackPage } from "@/api/dashboard";
import { TrackBrowserView } from "./track-browser";

const page: TrackPage = {
  total: 2,
  offset: 0,
  limit: 100,
  items: [
    {
      position: 1,
      video_id: "shared-video",
      title: "Needs replacement",
      artist: "Artist A",
      album: "Album A",
      album_artist: null,
      year: 2024,
      duration_seconds: 241,
      thumbnail_url: null,
      download_status: "downloaded",
      available_locally: true,
      last_error: null,
      codec: "opus",
      bitrate_kbps: 128,
      sample_rate_hz: 48_000,
      channels: 2,
      measured_at: "2026-07-27T09:02:00Z",
      downloaded_at: "2026-07-27T09:02:00Z",
      updated_at: "2026-07-27T09:02:00Z",
    },
    {
      position: 2,
      video_id: "shared-video",
      title: "Repeated occurrence",
      artist: "Artist A",
      album: null,
      album_artist: null,
      year: null,
      duration_seconds: null,
      thumbnail_url: null,
      download_status: "missing",
      available_locally: false,
      last_error: null,
      codec: null,
      bitrate_kbps: null,
      sample_rate_hz: null,
      channels: null,
      measured_at: null,
      downloaded_at: null,
      updated_at: "2026-07-27T09:02:00Z",
    },
  ],
};

describe("TrackBrowserView", () => {
  test("renders measured quality, catalog state, and server-derived actions", () => {
    const html = renderToStaticMarkup(
      <TrackBrowserView
        page={page}
        jobs={[]}
        jobsAreLoading={false}
        busyVideoIds={new Set()}
        onAction={() => undefined}
      />,
    );

    expect(html).toContain("128 kbps · Opus");
    expect(html).toContain("Low quality");
    expect(html).toContain("Downloaded");
    expect(html).toContain("Missing");
    expect(html).toContain("Redownload");
    expect(html).toContain("Download");
  });

  test("disables every repeated occurrence while its canonical track job is active", () => {
    const jobs = [
      {
        id: "active-job",
        track_video_id: "shared-video",
        status: "pending",
      },
    ] as unknown as Job[];

    const html = renderToStaticMarkup(
      <TrackBrowserView
        page={page}
        jobs={jobs}
        jobsAreLoading={false}
        busyVideoIds={new Set()}
        onAction={() => undefined}
      />,
    );

    expect(html.match(/disabled=""/g)?.length).toBe(2);
    expect(html.match(/>Queued<\/button>/g)?.length).toBe(2);
  });

  test("renders a useful filtered-empty state", () => {
    const html = renderToStaticMarkup(
      <TrackBrowserView
        page={{ items: [], total: 0, offset: 0, limit: 100 }}
        jobs={[]}
        jobsAreLoading={false}
        busyVideoIds={new Set()}
        onAction={() => undefined}
      />,
    );

    expect(html).toContain('role="status"');
    expect(html).toContain("No tracks match these filters");
  });

  test("does not let a stale queued catalog snapshot disable actions forever", () => {
    const queuedPage: TrackPage = {
      ...page,
      items: [
        {
          ...page.items[1]!,
          download_status: "queued",
        },
      ],
      total: 1,
    };

    const html = renderToStaticMarkup(
      <TrackBrowserView
        page={queuedPage}
        jobs={[]}
        jobsAreLoading={false}
        busyVideoIds={new Set()}
        onAction={() => undefined}
      />,
    );

    expect(html).not.toContain('disabled=""');
    expect(html).toContain(">Download</button>");
  });

  test("holds queued actions while the initial SSE snapshot is loading", () => {
    const queuedPage: TrackPage = {
      ...page,
      items: [
        {
          ...page.items[1]!,
          download_status: "queued",
        },
      ],
      total: 1,
    };

    const html = renderToStaticMarkup(
      <TrackBrowserView
        page={queuedPage}
        jobs={[]}
        jobsAreLoading
        busyVideoIds={new Set()}
        onAction={() => undefined}
      />,
    );

    expect(html).toContain('disabled=""');
    expect(html).toContain(">Queued</button>");
  });
});
