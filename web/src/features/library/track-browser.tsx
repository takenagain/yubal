import type { TrackAction } from "./library-model";
import type { Job } from "@/api/jobs";
import type { TrackItem, TrackPage } from "@/api/dashboard";
import {
  actionForTrack,
  findActiveTrackJob,
  formatQuality,
  isLowQuality,
} from "./library-model";

interface TrackBrowserViewProps {
  page: TrackPage;
  jobs: Job[];
  jobsAreLoading: boolean;
  busyVideoIds: ReadonlySet<string>;
  onAction: (track: TrackItem, action: TrackAction) => void;
}

function titleCase(value: string): string {
  return value
    .split("_")
    .map((word) => word[0]?.toUpperCase() + word.slice(1))
    .join(" ");
}

function formatDuration(seconds: number | null): string {
  if (seconds === null || seconds < 0) return "—";
  const minutes = Math.floor(seconds / 60);
  const remainder = Math.floor(seconds % 60);
  return `${minutes}:${String(remainder).padStart(2, "0")}`;
}

function TrackRow({
  track,
  jobs,
  jobsAreLoading,
  busyVideoIds,
  onAction,
}: {
  track: TrackItem;
  jobs: Job[];
  jobsAreLoading: boolean;
  busyVideoIds: ReadonlySet<string>;
  onAction: TrackBrowserViewProps["onAction"];
}) {
  const action = actionForTrack(track);
  const activeJob = findActiveTrackJob(jobs, track.video_id);
  const isBusy =
    Boolean(activeJob) ||
    busyVideoIds.has(track.video_id) ||
    (jobsAreLoading &&
      (track.download_status === "queued" ||
        track.download_status === "replacing"));
  const lowQuality = isLowQuality(track);

  return (
    <tr className="border-divider border-t">
      <td className="text-foreground-400 px-3 py-3 text-right font-mono text-xs">
        {track.position}
      </td>
      <td className="min-w-52 px-3 py-3">
        <p className="font-medium">{track.title}</p>
        <p className="text-foreground-500 text-sm">
          {track.artist}
          {track.album ? ` · ${track.album}` : ""}
        </p>
      </td>
      <td className="px-3 py-3">
        <span className="bg-content2 rounded-full px-2 py-1 text-xs">
          {titleCase(track.download_status)}
        </span>
      </td>
      <td className="px-3 py-3">
        <p className="font-mono text-sm whitespace-nowrap">
          {formatQuality(track)}
        </p>
        {lowQuality && (
          <span className="text-warning text-xs font-medium">Low quality</span>
        )}
      </td>
      <td className="text-foreground-500 px-3 py-3 font-mono text-sm">
        {formatDuration(track.duration_seconds)}
      </td>
      <td className="px-3 py-3 text-right">
        <button
          type="button"
          disabled={isBusy}
          onClick={() => onAction(track, action)}
          aria-label={`${isBusy ? "Queued" : titleCase(action)} ${track.title} by ${track.artist}`}
          className="bg-primary text-primary-foreground disabled:bg-content3 disabled:text-foreground-400 rounded-lg px-3 py-2 text-sm font-medium disabled:cursor-wait"
        >
          {isBusy ? "Queued" : titleCase(action)}
        </button>
      </td>
    </tr>
  );
}

export function TrackBrowserView({
  page,
  jobs,
  jobsAreLoading,
  busyVideoIds,
  onAction,
}: TrackBrowserViewProps) {
  if (page.items.length === 0) {
    return (
      <div
        role="status"
        className="bg-content1 text-foreground-500 rounded-xl p-10 text-center"
      >
        No tracks match these filters.
      </div>
    );
  }

  return (
    <div className="bg-content1 overflow-x-auto rounded-xl">
      <table className="w-full border-collapse text-left">
        <caption className="sr-only">
          Playlist tracks, local availability, measured quality, and actions
        </caption>
        <thead>
          <tr className="text-foreground-500 text-xs uppercase">
            <th scope="col" className="px-3 py-3 text-right">
              #
            </th>
            <th scope="col" className="px-3 py-3">
              Track
            </th>
            <th scope="col" className="px-3 py-3">
              Status
            </th>
            <th scope="col" className="px-3 py-3">
              Measured quality
            </th>
            <th scope="col" className="px-3 py-3">
              Length
            </th>
            <th scope="col" className="px-3 py-3 text-right">
              Action
            </th>
          </tr>
        </thead>
        <tbody>
          {page.items.map((track) => (
            <TrackRow
              key={`${track.position}:${track.video_id}`}
              track={track}
              jobs={jobs}
              jobsAreLoading={jobsAreLoading}
              busyVideoIds={busyVideoIds}
              onAction={onAction}
            />
          ))}
        </tbody>
      </table>
    </div>
  );
}
