import type { LogEntry } from "@/api/logs";
import { LogLine } from "@/features/logs/log-line";
import {
  sanitizeActivityEntry,
  selectActivityEntries,
} from "./status-selectors";

interface StatusActivityViewProps {
  entries: readonly LogEntry[];
  isOffline: boolean;
}

export function StatusActivityView({
  entries,
  isOffline,
}: StatusActivityViewProps) {
  const activity = selectActivityEntries(entries).map(sanitizeActivityEntry);

  return (
    <section
      aria-labelledby="backup-activity-title"
      className="bg-content1 rounded-xl p-4 shadow-sm sm:p-6"
    >
      <div className="mb-4">
        <h2 id="backup-activity-title" className="text-lg font-semibold">
          Backup activity
        </h2>
        <p className="text-foreground-500 text-sm">
          Current session milestones and fixed-category diagnostics
        </p>
      </div>

      {isOffline && (
        <p
          role="alert"
          className="bg-warning/10 text-warning mb-3 rounded-lg p-3 text-sm"
        >
          Activity stream is reconnecting.
        </p>
      )}

      {activity.length === 0 ? (
        <p role="status" className="text-foreground-500 py-6 text-center">
          No backup activity yet.
        </p>
      ) : (
        <ol className="space-y-2 font-mono text-xs">
          {activity.map((entry, index) => {
            const isError = ["WARNING", "ERROR", "CRITICAL"].includes(
              entry.level.toUpperCase(),
            );
            return (
              <li
                key={`${entry.timestamp}:${index}`}
                role={isError ? "alert" : undefined}
                className={
                  isError
                    ? "border-warning/30 bg-warning/5 rounded-lg border p-2"
                    : "border-divider border-b py-2 last:border-0"
                }
              >
                <LogLine entry={entry} />
              </li>
            );
          })}
        </ol>
      )}
    </section>
  );
}
