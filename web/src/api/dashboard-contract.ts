import type { components } from "./schema";

export type CatalogStatus =
  components["schemas"]["TrackItem"]["download_status"];
export type Job = components["schemas"]["Job"];
export type CatalogCounts = components["schemas"]["CatalogCountsResponse"];
export type SubscriptionOverview =
  components["schemas"]["SubscriptionOverview"];
export type TrackItem = components["schemas"]["TrackItem"];
export type TrackPage = components["schemas"]["TrackPageResponse"];
export type JobActionResult = components["schemas"]["JobActionResponse"];
export type DashboardStatus = components["schemas"]["BackupStatusResponse"];

export interface TrackQuery {
  q?: string;
  status?: "downloaded" | "missing" | "failed";
  quality_below?: number;
  offset: number;
  limit: number;
}
