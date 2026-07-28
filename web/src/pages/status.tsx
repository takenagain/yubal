import { useJobs } from "@/features/jobs/jobs-context";
import { useLogsContext } from "@/features/logs/logs-context";
import { StatusActivityView } from "@/features/status/status-activity";
import { StatusPanel } from "@/features/status/status-panel";

export function StatusPage() {
  const { isOffline: jobsAreOffline } = useJobs();
  const { lines, isOffline: logsAreOffline } = useLogsContext();

  return (
    <>
      <header className="mb-6">
        <h1 className="text-2xl font-bold">Backup status</h1>
        <p className="text-foreground-500 mt-1 text-sm">
          Watch the durable queue, current track, output quality, and recent
          activity.
        </p>
      </header>
      <div className="flex flex-col gap-6">
        <StatusPanel />
        <StatusActivityView
          entries={lines.map((line) => line.entry)}
          isOffline={jobsAreOffline || logsAreOffline}
        />
      </div>
    </>
  );
}
