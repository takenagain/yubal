import type { LogEntry } from "@/api/logs";

export interface CurrentActivity {
  phase: LogEntry["phase"];
  currentItem: string;
  current: number | null;
  total: number | null;
}

export function sessionLogs(entries: readonly LogEntry[]): LogEntry[] {
  let latestHeader = -1;
  for (let index = entries.length - 1; index >= 0; index -= 1) {
    if (entries[index]?.entry_type === "header") {
      latestHeader = index;
      break;
    }
  }
  return entries.slice(latestHeader === -1 ? 0 : latestHeader);
}

export function selectCurrentActivity(
  entries: readonly LogEntry[],
): CurrentActivity {
  const currentSession = sessionLogs(entries);
  const phase = [...currentSession]
    .reverse()
    .find((entry) => entry.entry_type === "phase");
  const track = [...currentSession]
    .reverse()
    .find(
      (entry) =>
        entry.entry_type === "progress" &&
        entry.event_type === "track_download",
    );

  return {
    phase: phase?.phase ?? null,
    currentItem: track?.message ?? phase?.message ?? "Waiting",
    current: track?.current ?? null,
    total: track?.total ?? null,
  };
}

const STRUCTURED_ACTIVITY_TYPES = new Set<LogEntry["entry_type"]>([
  "header",
  "phase",
  "progress",
  "status",
  "stats",
  "file",
]);
const ACTIVITY_ERROR_LEVELS = new Set(["WARNING", "ERROR", "CRITICAL"]);

export function selectActivityEntries(
  entries: readonly LogEntry[],
): LogEntry[] {
  return sessionLogs(entries).filter(
    (entry) =>
      STRUCTURED_ACTIVITY_TYPES.has(entry.entry_type) ||
      ACTIVITY_ERROR_LEVELS.has(entry.level.toUpperCase()),
  );
}

function diagnosticCategory(entry: LogEntry): string | null {
  const level = entry.level.toUpperCase();
  if (level === "WARNING") return "Backup warning";
  if (level === "ERROR") return "Backup error";
  if (level === "CRITICAL") return "Critical backup error";
  if (entry.status === "failed") return "Backup item failed";
  return null;
}

export function sanitizeActivityEntry(entry: LogEntry): LogEntry {
  const category = diagnosticCategory(entry);
  if (category !== null) {
    return {
      ...entry,
      entry_type: "default",
      level: ACTIVITY_ERROR_LEVELS.has(entry.level.toUpperCase())
        ? entry.level
        : "ERROR",
      message: category,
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
    };
  }

  return {
    ...entry,
    message: entry.entry_type === "file" ? "File updated" : entry.message,
    file_path: null,
  };
}
