import type { JobStatus } from "@/api/jobs";
import { isActive } from "@/lib/job-status";

export const DEFAULT_TRACK_PAGE_SIZE = 100;
export const LOW_QUALITY_THRESHOLD_KBPS = 192;

export type TrackFilter = "all" | "downloaded" | "missing" | "failed" | "low";

type CatalogStatus = Exclude<TrackFilter, "all" | "low">;

export interface TrackQueryInput {
  search: string;
  filter: TrackFilter;
  offset: number;
  limit?: number;
}

export interface TrackQuery {
  q?: string;
  status?: CatalogStatus;
  quality_below?: number;
  offset: number;
  limit: number;
}

export interface QualityMeasurement {
  bitrate_kbps: number | null;
  codec: string | null;
}

export interface TrackAvailability {
  available_locally: boolean;
}

export type TrackAction = "download" | "redownload";

export interface TrackJob {
  id: string;
  track_video_id: string | null;
  status: JobStatus;
}

export interface SubscriptionJob {
  id: string;
  subscription_id: string | null;
  status: JobStatus;
}

interface TrackPageRange {
  items: readonly unknown[];
  total: number;
  offset: number;
  limit: number;
}

export function buildTrackQuery(input: TrackQueryInput): TrackQuery {
  const query: TrackQuery = {
    offset: input.offset,
    limit: input.limit ?? DEFAULT_TRACK_PAGE_SIZE,
  };
  const search = input.search.trim();

  if (search) {
    query.q = search;
  }
  if (input.filter === "low") {
    query.quality_below = LOW_QUALITY_THRESHOLD_KBPS;
  } else if (input.filter !== "all") {
    query.status = input.filter;
  }

  return query;
}

function formatCodec(codec: string | null): string | null {
  const normalized = codec?.trim().toLowerCase();
  if (!normalized) return null;

  if (normalized === "opus") return "Opus";
  if (normalized === "mp3" || normalized === "m4a") {
    return normalized.toUpperCase();
  }
  return normalized.toUpperCase();
}

export function formatQuality(measurement: QualityMeasurement): string {
  const bitrate = measurement.bitrate_kbps;
  if (bitrate === null || !Number.isFinite(bitrate) || bitrate <= 0) {
    return "Unknown";
  }

  const bitrateLabel = `${Math.round(bitrate)} kbps`;
  const codecLabel = formatCodec(measurement.codec);
  return codecLabel ? `${bitrateLabel} · ${codecLabel}` : bitrateLabel;
}

export function isLowQuality(
  measurement: QualityMeasurement,
  thresholdKbps = LOW_QUALITY_THRESHOLD_KBPS,
): boolean {
  const bitrate = measurement.bitrate_kbps;
  return (
    bitrate !== null &&
    Number.isFinite(bitrate) &&
    bitrate > 0 &&
    bitrate < thresholdKbps
  );
}

export function actionForTrack(track: TrackAvailability): TrackAction {
  return track.available_locally ? "redownload" : "download";
}

export function findActiveTrackJob<T extends TrackJob>(
  jobs: readonly T[],
  videoId: string,
): T | undefined {
  return jobs.find(
    (job) => job.track_video_id === videoId && isActive(job.status),
  );
}

export function clampTrackPageOffset(
  total: number,
  offset: number,
  limit: number,
): number {
  if (total <= 0 || limit <= 0) return 0;
  const lastPageOffset = Math.floor((total - 1) / limit) * limit;
  return Math.min(Math.max(0, offset), lastPageOffset);
}

export function formatTrackPageRange(page: TrackPageRange): string {
  if (page.total === 0) return "0 tracks";
  if (page.items.length === 0) return `0 of ${page.total}`;

  const start = Math.min(page.offset + 1, page.total);
  const end = Math.min(page.offset + page.items.length, page.total);
  return `${start}–${end} of ${page.total}`;
}

export function subscriptionOverviewRefreshKey(
  jobs: readonly SubscriptionJob[],
  subscriptionId: string,
): string {
  return jobs
    .filter((job) => job.subscription_id === subscriptionId)
    .map((job) => `${job.id}:${job.status}`)
    .sort()
    .join("|");
}

export function subscriptionListRefreshKey(
  jobs: readonly SubscriptionJob[],
): string {
  return jobs
    .filter((job) => job.subscription_id !== null)
    .map((job) => `${job.subscription_id}:${job.id}:${job.status}`)
    .sort()
    .join("|");
}
