interface LibraryLoadStatesProps {
  overviewError: string | null;
  tracksError: string | null;
  hasOverview: boolean;
  hasPage: boolean;
  overviewLoading: boolean;
  tracksLoading: boolean;
  jobsOffline: boolean;
}

export function LibraryLoadStates({
  overviewError,
  tracksError,
  hasOverview,
  hasPage,
  overviewLoading,
  tracksLoading,
  jobsOffline,
}: LibraryLoadStatesProps) {
  return (
    <>
      {jobsOffline && (
        <p
          role="status"
          className="bg-warning/10 text-warning mb-3 rounded-lg p-3 text-sm"
        >
          Live job updates are reconnecting; track actions remain available, but
          their status may be delayed.
        </p>
      )}
      {overviewLoading && !hasOverview && (
        <p role="status" className="text-foreground-500 mb-3 text-sm">
          Loading playlist summary…
        </p>
      )}
      {overviewError && (
        <p
          role="alert"
          className="bg-warning/10 text-warning mb-3 rounded-lg p-3 text-sm"
        >
          {overviewError}
          {hasPage && " Tracks remain available below."}
        </p>
      )}
      {tracksLoading && !hasPage && (
        <p role="status" className="bg-content1 rounded-xl p-10 text-center">
          Loading playlist tracks…
        </p>
      )}
      {tracksError && (
        <p
          role="alert"
          className="bg-danger/10 text-danger mb-3 rounded-lg p-3 text-sm"
        >
          {tracksError}
          {hasPage && " Showing the last loaded page."}
        </p>
      )}
    </>
  );
}
