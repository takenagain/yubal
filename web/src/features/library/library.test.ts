import { describe, expect, test } from "bun:test";
import {
  actionForTrack,
  buildTrackQuery,
  clampTrackPageOffset,
  findActiveTrackJob,
  formatTrackPageRange,
  formatQuality,
  isLowQuality,
  subscriptionListRefreshKey,
  subscriptionOverviewRefreshKey,
} from "./library-model";

describe("buildTrackQuery", () => {
  test("omits blank search and the all-status filter", () => {
    expect(
      buildTrackQuery({
        search: "   ",
        filter: "all",
        offset: 0,
      }),
    ).toEqual({
      offset: 0,
      limit: 100,
    });
  });

  test("trims search and emits an exact download-status filter", () => {
    expect(
      buildTrackQuery({
        search: "  bohemian rhapsody  ",
        filter: "failed",
        offset: 200,
      }),
    ).toEqual({
      q: "bohemian rhapsody",
      status: "failed",
      offset: 200,
      limit: 100,
    });
  });

  test("emits the measured low-quality threshold without a status filter", () => {
    expect(
      buildTrackQuery({
        search: "",
        filter: "low",
        offset: 100,
      }),
    ).toEqual({
      quality_below: 192,
      offset: 100,
      limit: 100,
    });
  });

  test("supports every explicit catalog status offered by the filter", () => {
    for (const status of ["downloaded", "missing", "failed"] as const) {
      expect(
        buildTrackQuery({
          search: "",
          filter: status,
          offset: 0,
        }),
      ).toEqual({
        status,
        offset: 0,
        limit: 100,
      });
    }
  });
});

describe("measured quality", () => {
  test("formats measured saved-file quality", () => {
    expect(formatQuality({ bitrate_kbps: 258.056, codec: "opus" })).toBe(
      "258 kbps · Opus",
    );
    expect(formatQuality({ bitrate_kbps: 256, codec: "mp3" })).toBe(
      "256 kbps · MP3",
    );
    expect(formatQuality({ bitrate_kbps: 192, codec: null })).toBe("192 kbps");
  });

  test("reports unknown when no valid bitrate measurement exists", () => {
    expect(formatQuality({ bitrate_kbps: null, codec: "opus" })).toBe(
      "Unknown",
    );
    expect(formatQuality({ bitrate_kbps: 0, codec: "opus" })).toBe("Unknown");
    expect(formatQuality({ bitrate_kbps: Number.NaN, codec: "opus" })).toBe(
      "Unknown",
    );
  });

  test("classifies low quality from the raw value rather than rounded text", () => {
    const roundedToThreshold = { bitrate_kbps: 191.6, codec: "opus" };

    expect(formatQuality(roundedToThreshold)).toBe("192 kbps · Opus");
    expect(isLowQuality(roundedToThreshold)).toBe(true);
    expect(isLowQuality({ bitrate_kbps: 192, codec: "opus" })).toBe(false);
    expect(isLowQuality({ bitrate_kbps: null, codec: null })).toBe(false);
  });
});

describe("track actions", () => {
  test("uses server-confirmed local availability to choose the action", () => {
    expect(actionForTrack({ available_locally: true })).toBe("redownload");
    expect(actionForTrack({ available_locally: false })).toBe("download");
  });

  test("marks every repeated occurrence busy for one active track job", () => {
    const jobs = [
      {
        id: "other-track",
        subscription_id: "subscription-a",
        track_video_id: "different-video",
        status: "pending",
      },
      {
        id: "active-track",
        subscription_id: "subscription-a",
        track_video_id: "shared-video",
        status: "downloading",
      },
      {
        id: "same-video-other-playlist",
        subscription_id: "subscription-b",
        track_video_id: "shared-video",
        status: "pending",
      },
    ] as const;
    const repeatedOccurrences = [
      { position: 2, video_id: "shared-video" },
      { position: 17, video_id: "shared-video" },
    ];

    expect(
      repeatedOccurrences.map(
        (track) => findActiveTrackJob(jobs, track.video_id)?.id,
      ),
    ).toEqual(["active-track", "active-track"]);
  });

  test("does not treat a terminal track job as busy", () => {
    const jobs = [
      {
        id: "finished-track",
        subscription_id: "subscription-a",
        track_video_id: "video-1",
        status: "completed",
      },
    ] as const;

    expect(findActiveTrackJob(jobs, "video-1")).toBeUndefined();
  });

  test("treats a canonical track queued through another playlist as busy", () => {
    const jobs = [
      {
        id: "other-playlist-track",
        subscription_id: "subscription-b",
        track_video_id: "shared-video",
        status: "pending",
      },
    ] as const;

    expect(findActiveTrackJob(jobs, "shared-video")?.id).toBe(
      "other-playlist-track",
    );
  });
});

describe("pagination", () => {
  test("clamps an offset to the last real page when totals shrink", () => {
    expect(clampTrackPageOffset(45, 200, 100)).toBe(0);
    expect(clampTrackPageOffset(245, 300, 100)).toBe(200);
    expect(clampTrackPageOffset(0, 300, 100)).toBe(0);
  });

  test("never formats an impossible item range", () => {
    expect(
      formatTrackPageRange({
        items: [],
        total: 45,
        offset: 200,
        limit: 100,
      }),
    ).toBe("0 of 45");
    expect(
      formatTrackPageRange({
        items: [{ position: 101 }],
        total: 101,
        offset: 100,
        limit: 100,
      }),
    ).toBe("101–101 of 101");
    expect(
      formatTrackPageRange({ items: [], total: 0, offset: 0, limit: 100 }),
    ).toBe("0 tracks");
  });
});

describe("subscription overview refresh", () => {
  test("changes only for relevant durable-job lifecycle transitions", () => {
    const pending = [
      {
        id: "relevant",
        subscription_id: "subscription-a",
        status: "pending",
        progress: 0,
      },
      {
        id: "unrelated",
        subscription_id: "subscription-b",
        status: "downloading",
        progress: 10,
      },
    ] as const;
    const active = [
      { ...pending[0], status: "downloading" as const, progress: 20 },
      { ...pending[1], progress: 90 },
    ] as const;
    const progressOnly = [
      { ...active[0], progress: 80 },
      { ...active[1], progress: 95 },
    ] as const;

    expect(subscriptionOverviewRefreshKey(pending, "subscription-a")).not.toBe(
      subscriptionOverviewRefreshKey(active, "subscription-a"),
    );
    expect(subscriptionOverviewRefreshKey(active, "subscription-a")).toBe(
      subscriptionOverviewRefreshKey(progressOnly, "subscription-a"),
    );
    expect(subscriptionOverviewRefreshKey(pending, "subscription-a")).toBe(
      subscriptionOverviewRefreshKey(
        [{ ...pending[0] }, { ...pending[1], status: "completed" }],
        "subscription-a",
      ),
    );
  });

  test("refreshes the playlist list for lifecycle changes, not progress ticks", () => {
    const pending = [
      {
        id: "job-a",
        subscription_id: "subscription-a",
        status: "pending",
        progress: 0,
      },
      {
        id: "standalone",
        subscription_id: null,
        status: "downloading",
        progress: 10,
      },
    ] as const;
    const active = [
      { ...pending[0], status: "downloading" as const, progress: 20 },
      { ...pending[1], progress: 90 },
    ] as const;
    const progressOnly = [
      { ...active[0], progress: 80 },
      { ...active[1], progress: 95 },
    ] as const;

    expect(subscriptionListRefreshKey(pending)).not.toBe(
      subscriptionListRefreshKey(active),
    );
    expect(subscriptionListRefreshKey(active)).toBe(
      subscriptionListRefreshKey(progressOnly),
    );
    expect(subscriptionListRefreshKey(pending)).toBe(
      subscriptionListRefreshKey([
        pending[0],
        { ...pending[1], status: "completed" },
      ]),
    );
  });
});
