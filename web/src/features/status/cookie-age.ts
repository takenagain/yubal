export type CookieRefreshState =
  | "fresh"
  | "recommended"
  | "overdue"
  | "unavailable";

export interface CookieAgeStatus {
  configured: boolean;
  modified_at: string | null;
  age_seconds: number | null;
  remaining_low_seconds: number;
  remaining_high_seconds: number;
  refresh_state: CookieRefreshState;
}

function remainingHours(seconds: number): number {
  if (!Number.isFinite(seconds) || seconds <= 0) return 0;
  return Math.ceil(seconds / 3_600);
}

export function formatCookieAge(status: CookieAgeStatus): string {
  if (!status.configured || status.refresh_state === "unavailable") {
    return "Cookies unavailable";
  }

  if (status.refresh_state === "overdue") {
    return "Refresh overdue";
  }

  if (status.refresh_state === "recommended") {
    const high = remainingHours(status.remaining_high_seconds);
    const unit = high === 1 ? "hour" : "hours";
    return `Refresh recommended; may have up to ${high} ${unit} remaining`;
  }

  const low = remainingHours(status.remaining_low_seconds);
  const high = remainingHours(status.remaining_high_seconds);
  return `Approximately ${low}–${high} hours remaining`;
}
