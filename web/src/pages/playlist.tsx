import { Link } from "@tanstack/react-router";
import { useState, type FormEvent } from "react";
import { useJobs } from "@/features/jobs/jobs-context";
import { CatalogSummary } from "@/features/library/catalog-summary";
import { LibraryLoadStates } from "@/features/library/library-load-states";
import { TrackBrowserView } from "@/features/library/track-browser";
import { usePlaylistLibrary } from "@/features/library/use-playlist-library";
import {
  formatTrackPageRange,
  type TrackFilter,
} from "@/features/library/library-model";
import { ArrowLeftIcon, ChevronLeftIcon, ChevronRightIcon } from "lucide-react";

export function PlaylistPage({ subscriptionId }: { subscriptionId: string }) {
  const {
    jobs,
    isLoading: jobsAreLoading,
    isOffline: jobsAreOffline,
  } = useJobs();
  const library = usePlaylistLibrary(subscriptionId, jobs);
  const [searchDraft, setSearchDraft] = useState("");
  const page = library.page;

  const submitSearch = (event: FormEvent) => {
    event.preventDefault();
    library.setSearch(searchDraft);
  };

  return (
    <>
      <Link
        to="/playlists"
        className="text-foreground-500 hover:text-primary mb-4 inline-flex items-center gap-2 text-sm"
      >
        <ArrowLeftIcon className="h-4 w-4" />
        All playlists
      </Link>

      <header className="mb-6">
        <h1 className="text-2xl font-bold">
          {library.overview?.name ?? "Playlist library"}
        </h1>
        <p className="text-foreground-500 mt-1 text-sm">
          Search the durable catalog, inspect measured file quality, and queue
          individual repairs.
        </p>
      </header>

      {library.overview && (
        <section aria-label="Playlist library summary" className="mb-5">
          <CatalogSummary
            counts={library.overview.catalog_counts}
            maxItems={library.overview.max_items}
            variant="detail"
          />
        </section>
      )}

      <form
        onSubmit={submitSearch}
        role="search"
        className="mb-5 grid gap-2 sm:grid-cols-[1fr_auto_auto]"
      >
        <label className="sr-only" htmlFor="track-search">
          Search playlist tracks
        </label>
        <input
          id="track-search"
          type="search"
          maxLength={200}
          value={searchDraft}
          onChange={(event) => setSearchDraft(event.target.value)}
          placeholder="Search title, artist, or album"
          className="border-divider bg-content1 rounded-lg border px-3 py-2"
        />
        <label className="sr-only" htmlFor="track-filter">
          Filter tracks
        </label>
        <select
          id="track-filter"
          value={library.filter}
          onChange={(event) => {
            const value = event.target.value;
            if (isTrackFilter(value)) library.setFilter(value);
          }}
          className="border-divider bg-content1 rounded-lg border px-3 py-2"
        >
          <option value="all">All statuses</option>
          <option value="downloaded">Downloaded</option>
          <option value="missing">Missing</option>
          <option value="failed">Failed</option>
          <option value="low">Low quality (&lt;192 kbps)</option>
        </select>
        <button
          type="submit"
          className="bg-primary text-primary-foreground rounded-lg px-4 py-2 font-medium"
        >
          Search
        </button>
      </form>

      {library.actionNotice && (
        <p
          role="status"
          aria-live="polite"
          className="bg-success/10 text-success mb-4 rounded-lg p-3 text-sm"
        >
          {library.actionNotice}
        </p>
      )}
      {library.actionError && (
        <p
          role="alert"
          className="bg-danger/10 text-danger mb-4 rounded-lg p-3 text-sm"
        >
          {library.actionError}
        </p>
      )}
      <LibraryLoadStates
        overviewError={library.overviewError}
        tracksError={library.tracksError}
        hasOverview={library.overview !== null}
        hasPage={page !== null}
        overviewLoading={library.overviewLoading}
        tracksLoading={library.tracksLoading}
        jobsOffline={jobsAreOffline}
      />
      {page ? (
        <>
          <TrackBrowserView
            page={page}
            jobs={jobs}
            jobsAreLoading={jobsAreLoading}
            busyVideoIds={library.busyVideoIds}
            onAction={(track, action) =>
              void library.runTrackAction(track, action)
            }
          />
          <nav
            aria-label="Track pages"
            className="mt-4 flex items-center justify-between gap-3"
          >
            <button
              type="button"
              disabled={page.offset === 0 || library.tracksLoading}
              onClick={() =>
                library.setOffset(Math.max(0, page.offset - page.limit))
              }
              className="bg-content1 rounded-lg px-3 py-2 text-sm disabled:opacity-40"
            >
              <ChevronLeftIcon className="mr-1 inline h-4 w-4" />
              Previous
            </button>
            <span className="text-foreground-500 text-center text-sm">
              {formatTrackPageRange(page)}
            </span>
            <button
              type="button"
              disabled={
                page.offset + page.items.length >= page.total ||
                library.tracksLoading
              }
              onClick={() => library.setOffset(page.offset + page.limit)}
              className="bg-content1 rounded-lg px-3 py-2 text-sm disabled:opacity-40"
            >
              Next
              <ChevronRightIcon className="ml-1 inline h-4 w-4" />
            </button>
          </nav>
        </>
      ) : null}
    </>
  );
}

function isTrackFilter(value: string): value is TrackFilter {
  return (
    value === "all" ||
    value === "downloaded" ||
    value === "missing" ||
    value === "failed" ||
    value === "low"
  );
}
