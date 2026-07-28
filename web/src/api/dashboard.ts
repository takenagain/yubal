import type { TrackAction } from "@/features/library/library-model";
import type {
  DashboardStatus,
  JobActionResult,
  SubscriptionOverview,
  TrackPage,
  TrackQuery,
} from "./dashboard-contract";

export type {
  CatalogCounts,
  CatalogStatus,
  DashboardStatus,
  JobActionResult,
  SubscriptionOverview,
  TrackItem,
  TrackPage,
  TrackQuery,
} from "./dashboard-contract";

function apiPath(path: string): string {
  if (typeof document === "undefined") return `/api${path}`;
  const basePath = new URL(document.baseURI).pathname.replace(/\/$/, "");
  return `${basePath}/api${path}`;
}

async function requestJson<T>(path: string, init: RequestInit): Promise<T> {
  const response = await fetch(apiPath(path), {
    ...init,
    headers: { Accept: "application/json", ...init.headers },
  });

  if (!response.ok) {
    let message = `Request failed (${response.status})`;
    try {
      const body: unknown = await response.json();
      if (
        typeof body === "object" &&
        body !== null &&
        "message" in body &&
        typeof body.message === "string" &&
        body.message.trim()
      ) {
        message = body.message;
      }
    } catch {
      // Keep the status-only fallback when the response is not JSON.
    }
    throw new Error(message);
  }

  // Runtime JSON enters the app in this single, explicitly typed boundary.
  return response.json() as Promise<T>;
}

function queryString(query: TrackQuery): string {
  const params = new URLSearchParams();
  if (query.q) params.set("q", query.q);
  if (query.status) params.set("status", query.status);
  if (query.quality_below !== undefined) {
    params.set("quality_below", String(query.quality_below));
  }
  params.set("offset", String(query.offset));
  params.set("limit", String(query.limit));
  return params.toString();
}

export function getDashboardStatus(
  signal?: AbortSignal,
): Promise<DashboardStatus> {
  return requestJson("/status", { method: "GET", signal });
}

export function listSubscriptionOverviews(
  signal?: AbortSignal,
): Promise<{ items: SubscriptionOverview[] }> {
  return requestJson("/subscriptions", { method: "GET", signal });
}

export function getSubscriptionOverview(
  subscriptionId: string,
  signal?: AbortSignal,
): Promise<SubscriptionOverview> {
  return requestJson(`/subscriptions/${encodeURIComponent(subscriptionId)}`, {
    method: "GET",
    signal,
  });
}

export function listPlaylistTracks(
  subscriptionId: string,
  query: TrackQuery,
  signal?: AbortSignal,
): Promise<TrackPage> {
  return requestJson(
    `/subscriptions/${encodeURIComponent(subscriptionId)}/tracks?${queryString(query)}`,
    { method: "GET", signal },
  );
}

export function queueTrackAction(
  subscriptionId: string,
  videoId: string,
  action: TrackAction,
): Promise<JobActionResult> {
  return requestJson(
    `/subscriptions/${encodeURIComponent(subscriptionId)}/tracks/${encodeURIComponent(videoId)}/${action}`,
    { method: "POST" },
  );
}
