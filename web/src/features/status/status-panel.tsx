import type { DashboardStatus } from "@/api/dashboard";
import { formatQuality } from "@/features/library/library-model";
import { formatCookieAge } from "./cookie-age";
import { useDashboardStatus } from "./use-dashboard-status";

interface StatusPanelViewProps {
  status: DashboardStatus | null;
  isLoading: boolean;
  error: string | null;
}

function guardLabel(state: DashboardStatus["quality_guard"]["state"]): string {
  return state
    .split("_")
    .map((word) => word[0]?.toUpperCase() + word.slice(1))
    .join(" ");
}

function Stat({ value, label }: { value: number; label: string }) {
  return (
    <div
      aria-label={`${value} ${label}`}
      className="bg-content2 rounded-lg px-3 py-2"
    >
      <strong className="block font-mono text-lg">{value}</strong>
      <span className="text-foreground-500 text-xs">{label}</span>
    </div>
  );
}

export function StatusPanelView({
  status,
  isLoading,
  error,
}: StatusPanelViewProps) {
  if (isLoading && !status) {
    return (
      <section
        role="status"
        aria-live="polite"
        className="bg-content1 rounded-xl p-6"
      >
        Loading backup status…
      </section>
    );
  }

  if (error && !status) {
    return (
      <section
        role="alert"
        className="border-danger/40 bg-danger/10 rounded-xl border p-6"
      >
        {error}
      </section>
    );
  }

  if (!status) {
    return (
      <section role="status" className="bg-content1 rounded-xl p-6">
        No backup activity is available yet.
      </section>
    );
  }

  const { batch, current_job: job, current_track: track } = status;
  const quality = status.latest_quality;
  const cookieEstimate = formatCookieAge(status.cookies);

  return (
    <section
      aria-labelledby="backup-status-title"
      className="bg-content1 rounded-xl p-4 shadow-sm sm:p-6"
    >
      <div className="mb-4 flex flex-wrap items-center justify-between gap-2">
        <div>
          <h2 id="backup-status-title" className="text-lg font-semibold">
            Backup status
          </h2>
          <p className="text-foreground-500 text-sm">
            Live queue and measured library health
          </p>
        </div>
        {error && (
          <span role="status" className="text-warning text-xs">
            Showing the last snapshot
          </span>
        )}
      </div>

      <div className="grid grid-cols-2 gap-2 sm:grid-cols-3 lg:grid-cols-6">
        <Stat value={batch.pending} label="queued" />
        <Stat value={batch.completed} label="completed" />
        <Stat value={batch.failed} label="failed" />
        <Stat value={batch.active} label="active" />
        <Stat value={batch.capped} label="capped" />
        <div
          aria-label={`${batch.processed} of ${batch.total} processed`}
          className="bg-content2 rounded-lg px-3 py-2"
        >
          <strong className="block font-mono text-lg">
            {batch.processed}/{batch.total}
          </strong>
          <span className="text-foreground-500 text-xs">processed</span>
        </div>
      </div>
      <div className="mt-3 flex items-center gap-3">
        <progress
          value={batch.overall_progress}
          max={100}
          aria-label={`${Math.round(batch.overall_progress)}% batch progress`}
          className="h-2 flex-1"
        />
        <span className="text-foreground-500 font-mono text-xs">
          {Math.round(batch.overall_progress)}%
        </span>
      </div>

      <div className="mt-4 grid gap-4 lg:grid-cols-2">
        <div className="bg-content2 rounded-lg p-4">
          <h3 className="text-foreground-500 mb-2 text-xs font-semibold uppercase">
            Current work
          </h3>
          {job ? (
            <>
              <div className="flex items-baseline justify-between gap-3">
                <p className="truncate font-medium">{job.title}</p>
                <span className="text-foreground-500 shrink-0 font-mono text-xs">
                  {Math.round(job.progress)}%
                </span>
              </div>
              <progress
                className="mt-2 h-2 w-full"
                value={job.progress}
                max={100}
                aria-label={`${job.title} progress`}
              />
              <p className="text-foreground-500 mt-2 text-sm">
                {track ? (
                  <>
                    {track.artist} — {track.title}{" "}
                    <span className="font-mono">
                      ({track.current} of {track.total})
                    </span>
                  </>
                ) : (
                  job.phase
                )}
              </p>
              {job.max_items !== null && (
                <p className="text-warning mt-2 text-xs">
                  Capped at {job.max_items} tracks
                </p>
              )}
            </>
          ) : (
            <p className="text-foreground-500 text-sm">Queue is idle.</p>
          )}
        </div>

        <div className="bg-content2 rounded-lg p-4">
          <h3 className="text-foreground-500 mb-2 text-xs font-semibold uppercase">
            Next jobs
          </h3>
          {status.next_jobs.length ? (
            <ol className="space-y-2">
              {status.next_jobs.map((next, index) => (
                <li key={next.id} className="flex gap-2 text-sm">
                  <span className="text-foreground-400 font-mono">
                    {index + 1}.
                  </span>
                  <span className="truncate">{next.title}</span>
                  {next.max_items !== null && (
                    <span className="text-warning shrink-0 text-xs">
                      cap {next.max_items}
                    </span>
                  )}
                </li>
              ))}
            </ol>
          ) : (
            <p className="text-foreground-500 text-sm">Nothing queued.</p>
          )}
        </div>
      </div>

      <div className="mt-4 grid gap-3 sm:grid-cols-3">
        <div>
          <p className="text-foreground-500 text-xs">Latest measured quality</p>
          <p className="text-sm font-medium">
            {quality ? formatQuality(quality) : "No measured output yet"}
          </p>
          {quality && (
            <p className="text-foreground-500 truncate text-xs">
              {quality.artist} — {quality.title}
            </p>
          )}
        </div>
        <div>
          <p className="text-foreground-500 text-xs">Quality guard</p>
          <p className="text-sm font-medium">
            {guardLabel(status.quality_guard.state)}
          </p>
          {status.quality_guard.threshold_kbps && (
            <p className="text-foreground-500 text-xs">
              Threshold {status.quality_guard.threshold_kbps} kbps
            </p>
          )}
          {status.quality_guard.required_streak != null &&
            status.quality_guard.consecutive_low != null && (
              <p className="text-foreground-500 text-xs">
                {status.quality_guard.consecutive_low} of{" "}
                {status.quality_guard.required_streak} consecutive low
                measurements
              </p>
            )}
        </div>
        <div>
          <p className="text-foreground-500 text-xs">Cookie age estimate</p>
          <button
            type="button"
            disabled
            aria-label={`Cookie refresh placeholder: ${cookieEstimate}`}
            title="Replace cookies.txt manually; browser refresh is not implemented."
            className="border-divider bg-content2 mt-1 w-full cursor-not-allowed rounded-lg border px-3 py-2 text-left opacity-80"
          >
            <span className="block text-sm font-medium">
              Refresh cookies manually
            </span>
            <span className="text-foreground-500 block text-xs">
              {cookieEstimate}
            </span>
          </button>
          <p className="text-foreground-500 text-xs">
            Countdown only; based on cookie file modification time
          </p>
        </div>
      </div>
    </section>
  );
}

export function StatusPanel() {
  const state = useDashboardStatus();
  return <StatusPanelView {...state} />;
}
