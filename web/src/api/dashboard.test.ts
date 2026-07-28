import { afterEach, describe, expect, test } from "bun:test";
import {
  getDashboardStatus,
  listPlaylistTracks,
  queueTrackAction,
} from "./dashboard";

const originalFetch = globalThis.fetch;

function installFetch(
  response: () => Response | Promise<Response>,
): Array<[RequestInfo | URL, RequestInit | undefined]> {
  const requests: Array<[RequestInfo | URL, RequestInit | undefined]> = [];
  globalThis.fetch = Object.assign(
    async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push([input, init]);
      return response();
    },
    { preconnect: originalFetch.preconnect },
  );
  return requests;
}

afterEach(() => {
  globalThis.fetch = originalFetch;
});

describe("dashboard API boundary", () => {
  test("polls the single status snapshot endpoint", async () => {
    const requests = installFetch(() =>
      Response.json({
        batch: {
          job_ids: [],
          total: 0,
          completed: 0,
          active: 0,
          pending: 0,
          failed: 0,
          cancelled: 0,
          processed: 0,
          capped: 0,
          overall_progress: 0,
        },
        current_job: null,
        current_track: null,
        next_jobs: [],
        latest_quality: null,
        quality_guard: { state: "unavailable" },
        cookies: {
          configured: false,
          modified_at: null,
          age_seconds: null,
          remaining_low_seconds: 0,
          remaining_high_seconds: 0,
          refresh_state: "unavailable",
        },
      }),
    );

    const result = await getDashboardStatus();

    expect(result.batch.total).toBe(0);
    expect(requests[0]?.[0]).toBe("/api/status");
    expect(requests[0]?.[1]).toMatchObject({ method: "GET" });
  });

  test("serializes search, measured-quality filter, and pagination", async () => {
    const requests = installFetch(() =>
      Response.json({ items: [], total: 0, offset: 100, limit: 100 }),
    );

    await listPlaylistTracks("subscription id", {
      q: "Björk & friends",
      quality_below: 192,
      offset: 100,
      limit: 100,
    });

    expect(requests[0]?.[0]).toBe(
      "/api/subscriptions/subscription%20id/tracks?q=Bj%C3%B6rk+%26+friends&quality_below=192&offset=100&limit=100",
    );
  });

  test("uses the server-selected action and reports deduplication", async () => {
    const requests = installFetch(() =>
      Response.json(
        { job_id: "existing-job", deduplicated: true },
        { status: 202 },
      ),
    );

    const result = await queueTrackAction(
      "subscription-a",
      "video/id",
      "redownload",
    );

    expect(result).toEqual({
      job_id: "existing-job",
      deduplicated: true,
    });
    expect(requests[0]?.[0]).toBe(
      "/api/subscriptions/subscription-a/tracks/video%2Fid/redownload",
    );
    expect(requests[0]?.[1]).toMatchObject({ method: "POST" });
  });

  test("surfaces a safe API message for accessible error states", async () => {
    installFetch(() =>
      Response.json({ message: "The download queue is full" }, { status: 409 }),
    );

    expect(
      queueTrackAction("subscription-a", "video-a", "download"),
    ).rejects.toThrow("The download queue is full");
  });
});
