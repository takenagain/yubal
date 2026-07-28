import { expect, test, type Page, type Route } from "@playwright/test";

const SUBSCRIPTION_ID = "11111111-1111-4111-8111-111111111111";
const NOW = "2026-07-28T09:00:00Z";

const counts = {
  total: 101,
  unknown: 0,
  missing: 1,
  queued: 0,
  downloaded: 99,
  failed: 1,
  replacing: 0,
};

const overview = {
  id: SUBSCRIPTION_ID,
  type: "playlist",
  url: "https://music.youtube.com/playlist?list=PLfixture",
  name: "Fixture Mix",
  enabled: true,
  max_items: 500,
  thumbnail_url: null,
  created_at: NOW,
  last_synced_at: NOW,
  catalog_counts: counts,
  current_job: null,
  last_completed_job: null,
};

const downloadedTrack = {
  position: 1,
  video_id: "downloaded-track",
  title: "Measured Song",
  artist: "Fixture Artist",
  album: "Fixture Album",
  album_artist: "Fixture Artist",
  year: 2026,
  duration_seconds: 185,
  thumbnail_url: null,
  download_status: "downloaded",
  available_locally: true,
  last_error: null,
  codec: "opus",
  bitrate_kbps: 258.056,
  sample_rate_hz: 48_000,
  channels: 2,
  measured_at: NOW,
  downloaded_at: NOW,
  updated_at: NOW,
};

const missingTrack = {
  ...downloadedTrack,
  position: 2,
  video_id: "missing-track",
  title: "Missing Song",
  artist: "Second Artist",
  album: null,
  year: null,
  duration_seconds: 201,
  download_status: "missing",
  available_locally: false,
  codec: null,
  bitrate_kbps: null,
  sample_rate_hz: null,
  channels: null,
  measured_at: null,
  downloaded_at: null,
};

const lowQualityTrack = {
  ...downloadedTrack,
  position: 3,
  video_id: "low-track",
  title: "Low Measured Song",
  bitrate_kbps: 128.2,
};

const lastPageTrack = {
  ...downloadedTrack,
  position: 101,
  video_id: "last-track",
  title: "Last Page Song",
};

function apiPath(url: string): string {
  const pathname = new URL(url).pathname;
  const apiIndex = pathname.indexOf("/api/");
  return apiIndex === -1 ? pathname : pathname.slice(apiIndex);
}

function json(route: Route, body: unknown, status = 200) {
  return route.fulfill({
    status,
    contentType: "application/json",
    body: JSON.stringify(body),
  });
}

function sse(route: Route, events: unknown[]) {
  return route.fulfill({
    status: 200,
    headers: {
      "cache-control": "no-cache",
      connection: "keep-alive",
      "content-type": "text/event-stream",
    },
    body: events.map((event) => `data: ${JSON.stringify(event)}\n\n`).join(""),
  });
}

function completeLog(overrides: Record<string, unknown>) {
  return {
    entry_type: "default",
    timestamp: "12:00:00",
    level: "INFO",
    message: "Backup activity",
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

async function mockDashboard(
  page: Page,
  onTrackAction?: (path: string) => void
) {
  await page.route("**/api/**", async (route) => {
    const request = route.request();
    const path = apiPath(request.url());
    const url = new URL(request.url());

    if (path === "/api/jobs/sse") {
      return sse(route, [{ type: "snapshot", jobs: [] }]);
    }
    if (path === "/api/logs/sse") {
      return sse(route, [
        completeLog({
          entry_type: "header",
          message: "Starting fixture backup",
          header: "Fixture Mix",
        }),
        completeLog({
          entry_type: "progress",
          message: "Fixture Artist - Current Song",
          event_type: "track_download",
          current: 41,
          total: 500,
          track_title: "Current Song",
          track_artist: "Fixture Artist",
        }),
        completeLog({
          level: "WARNING",
          message: "Authorization: Bearer secret-value /mnt/media/private/path",
        }),
      ]);
    }
    if (path === "/api/cookies/status") {
      return json(route, {
        configured: true,
        modified_at: NOW,
        age_seconds: 10_800,
        remaining_low_seconds: 10_800,
        remaining_high_seconds: 32_400,
        refresh_state: "fresh",
      });
    }
    if (path === "/api/status") {
      return json(route, {
        batch: {
          job_ids: ["active", "next-1", "next-2", "done"],
          total: 4,
          completed: 1,
          active: 1,
          pending: 2,
          failed: 0,
          cancelled: 0,
          processed: 1,
          capped: 3,
          overall_progress: 37.5,
        },
        current_job: {
          id: "active",
          subscription_id: SUBSCRIPTION_ID,
          title: "Fixture Mix",
          status: "downloading",
          phase: "downloading",
          progress: 42,
          max_items: 500,
        },
        current_track: {
          title: "Current Song",
          artist: "Fixture Artist",
          current: 41,
          total: 500,
        },
        next_jobs: [
          {
            id: "next-1",
            subscription_id: SUBSCRIPTION_ID,
            title: "Next Fixture Mix",
            status: "pending",
            max_items: 500,
          },
          {
            id: "next-2",
            subscription_id: SUBSCRIPTION_ID,
            title: "Uncapped Saved Playlist",
            status: "pending",
            max_items: null,
          },
        ],
        latest_quality: {
          video_id: "quality-track",
          title: "Premium Fixture",
          artist: "Fixture Artist",
          codec: "opus",
          bitrate_kbps: 274.4,
          sample_rate_hz: 48_000,
          channels: 2,
          measured_at: NOW,
        },
        quality_guard: {
          state: "armed",
          threshold_kbps: 150,
          required_streak: 5,
          consecutive_low: 0,
          last_bitrate_kbps: 274.4,
          last_measured_at: NOW,
        },
        cookies: {
          configured: true,
          modified_at: NOW,
          age_seconds: 10_800,
          remaining_low_seconds: 10_800,
          remaining_high_seconds: 32_400,
          refresh_state: "fresh",
        },
      });
    }
    if (path === "/api/subscriptions") {
      return json(route, { items: [overview] });
    }
    if (path === `/api/subscriptions/${SUBSCRIPTION_ID}`) {
      return json(route, overview);
    }
    if (path === `/api/subscriptions/${SUBSCRIPTION_ID}/tracks`) {
      const offset = Number(url.searchParams.get("offset") ?? 0);
      let items = [downloadedTrack, missingTrack];
      if (url.searchParams.get("q")) items = [missingTrack];
      if (url.searchParams.get("status") === "missing") items = [missingTrack];
      if (url.searchParams.get("quality_below") === "192") {
        items = [lowQualityTrack];
      }
      if (offset === 100) items = [lastPageTrack];
      return json(route, {
        items,
        total: offset === 100 ? 101 : 101,
        offset,
        limit: 100,
      });
    }
    if (
      request.method() === "POST" &&
      /^\/api\/subscriptions\/[^/]+\/tracks\/[^/]+\/(download|redownload)$/.test(
        path
      )
    ) {
      onTrackAction?.(path);
      return json(
        route,
        {
          job_id: path.includes("missing-track")
            ? "missing-job"
            : "replacement-job",
          deduplicated: false,
        },
        202
      );
    }

    return json(route, { detail: `Unhandled fixture request: ${path}` }, 404);
  });
}

test("shows watcher-equivalent status without exposing raw diagnostics", async ({
  page,
}) => {
  await mockDashboard(page);
  await page.goto("./status");

  await expect(
    page.getByRole("heading", { name: "Backup status", exact: true })
  ).toBeVisible();
  await expect(page.getByLabel("2 queued")).toBeVisible();
  await expect(page.getByLabel("1 completed")).toBeVisible();
  await expect(page.getByLabel("3 capped")).toBeVisible();
  await expect(page.getByLabel("1 of 4 processed")).toBeVisible();
  await expect(page.getByText("Fixture Artist — Current Song")).toBeVisible();
  await expect(page.getByText("Next Fixture Mix")).toBeVisible();
  await expect(page.getByText("274 kbps · Opus")).toBeVisible();
  await expect(page.getByText("Armed")).toBeVisible();
  await expect(
    page.getByText("0 of 5 consecutive low measurements")
  ).toBeVisible();
  await expect(
    page.getByRole("button", {
      name: "Cookie refresh placeholder: Approximately 3–9 hours remaining",
    })
  ).toBeDisabled();
  await expect(page.getByText("Backup warning").first()).toBeVisible();
  await expect(page.getByText("secret-value", { exact: false })).toHaveCount(0);
  await expect(
    page.getByText("/mnt/media/private/path", { exact: false })
  ).toHaveCount(0);
});

test("browses measured tracks and queues the correct durable actions", async ({
  page,
}) => {
  const actionPaths: string[] = [];
  await mockDashboard(page, (path) => actionPaths.push(path));
  await page.goto(`./playlists/${SUBSCRIPTION_ID}`);

  await expect(
    page.getByRole("heading", { name: "Fixture Mix" })
  ).toBeVisible();
  await expect(page.getByText("258 kbps · Opus")).toBeVisible();
  await expect(page.getByText("Unknown")).toBeVisible();

  await page
    .getByRole("button", {
      name: "Redownload Measured Song by Fixture Artist",
    })
    .click();
  await expect(
    page.getByRole("button", {
      name: "Queued Measured Song by Fixture Artist",
    })
  ).toBeDisabled();

  await page
    .getByRole("button", {
      name: "Download Missing Song by Second Artist",
    })
    .click();
  await expect(
    page.getByRole("button", {
      name: "Queued Missing Song by Second Artist",
    })
  ).toBeDisabled();

  expect(actionPaths).toEqual([
    `/api/subscriptions/${SUBSCRIPTION_ID}/tracks/downloaded-track/redownload`,
    `/api/subscriptions/${SUBSCRIPTION_ID}/tracks/missing-track/download`,
  ]);

  await page.getByLabel("Search playlist tracks").fill("Missing Song");
  await page.getByRole("button", { name: "Search" }).click();
  await expect(page.getByText("Missing Song", { exact: true })).toBeVisible();

  await page.getByLabel("Filter tracks").selectOption("low");
  await expect(page.getByText("Low Measured Song")).toBeVisible();
  await expect(page.getByText("128 kbps · Opus")).toBeVisible();
  await expect(page.getByText("Low quality", { exact: true })).toBeVisible();

  await page.getByLabel("Filter tracks").selectOption("all");
  await page.getByLabel("Search playlist tracks").fill("");
  await page.getByRole("button", { name: "Search" }).click();
  await page.getByRole("button", { name: "Next" }).click();
  await expect(page.getByText("Last Page Song")).toBeVisible();
  await expect(page.getByText("101 of 101")).toBeVisible();
});
