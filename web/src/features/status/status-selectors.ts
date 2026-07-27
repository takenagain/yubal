import type { Job } from "@/api/jobs";
import type { LogEntry } from "@/api/logs";
import { isFinished, isRunning } from "@/lib/job-status";

export const BATCH_GAP_MILLISECONDS = 30_000;

export interface BatchSummary {
  batch: Job[];
  total: number;
  completed: number;
  active: number;
  pending: number;
  failed: number;
  cancelled: number;
  capped: number;
  processed: number;
  overallProgress: number;
  currentJob: Job | undefined;
  nextJobs: Job[];
}

export interface CurrentActivity {
  phase: LogEntry["phase"];
  currentItem: string;
  current: number | null;
  total: number | null;
}

export function toFifoOrder<T>(newestFirst: readonly T[]): T[] {
  return [...newestFirst].reverse();
}

function createdAtMilliseconds(job: Job): number | null {
  if (!job.created_at) return null;
  const value = Date.parse(job.created_at);
  return Number.isFinite(value) ? value : null;
}

export function selectCurrentBatch(fifoJobs: readonly Job[]): Job[] {
  if (fifoJobs.length === 0) return [];

  const firstNonterminal = fifoJobs.findIndex((job) => !isFinished(job.status));
  const anchor =
    firstNonterminal === -1 ? fifoJobs.length - 1 : firstNonterminal;
  let start = anchor;

  while (start > 0) {
    const newer = createdAtMilliseconds(fifoJobs[start]!);
    const older = createdAtMilliseconds(fifoJobs[start - 1]!);
    if (
      newer === null ||
      older === null ||
      newer - older > BATCH_GAP_MILLISECONDS
    ) {
      break;
    }
    start -= 1;
  }

  return fifoJobs.slice(start);
}

function boundedProgress(job: Job): number {
  if (isFinished(job.status)) return 100;
  const progress = Number.isFinite(job.progress) ? job.progress : 0;
  return Math.max(0, Math.min(progress, 100));
}

export function summarizeBatch(fifoJobs: readonly Job[]): BatchSummary {
  const batch = selectCurrentBatch(fifoJobs);
  const total = batch.length;
  const completed = batch.filter((job) => job.status === "completed").length;
  const active = batch.filter((job) => isRunning(job.status)).length;
  const pending = batch.filter((job) => job.status === "pending").length;
  const failed = batch.filter((job) => job.status === "failed").length;
  const cancelled = batch.filter((job) => job.status === "cancelled").length;
  const capped = batch.filter((job) => job.max_items !== null).length;
  const processed = completed + failed + cancelled;
  const overallProgress =
    total === 0
      ? 0
      : batch.reduce((sum, job) => sum + boundedProgress(job), 0) / total;

  return {
    batch,
    total,
    completed,
    active,
    pending,
    failed,
    cancelled,
    capped,
    processed,
    overallProgress,
    currentJob: batch.find((job) => isRunning(job.status)),
    nextJobs: batch.filter((job) => job.status === "pending").slice(0, 3),
  };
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
