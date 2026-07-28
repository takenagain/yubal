import { describe, expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { LibraryLoadStates } from "./library-load-states";

describe("LibraryLoadStates", () => {
  test("reports an overview failure without hiding loaded tracks", () => {
    const html = renderToStaticMarkup(
      <LibraryLoadStates
        overviewError="Playlist summary failed"
        tracksError={null}
        hasOverview={false}
        hasPage
        overviewLoading={false}
        tracksLoading={false}
        jobsOffline={false}
      />,
    );

    expect(html).toContain("Playlist summary failed");
    expect(html).toContain("Tracks remain available below");
    expect(html).not.toContain("Could not load playlist tracks");
  });

  test("reports a track failure independently from a loaded overview", () => {
    const html = renderToStaticMarkup(
      <LibraryLoadStates
        overviewError={null}
        tracksError="Could not load playlist tracks"
        hasOverview
        hasPage={false}
        overviewLoading={false}
        tracksLoading={false}
        jobsOffline={false}
      />,
    );

    expect(html).toContain("Could not load playlist tracks");
    expect(html).not.toContain("Playlist summary failed");
  });

  test("warns that live action state is reconnecting without hiding tracks", () => {
    const html = renderToStaticMarkup(
      <LibraryLoadStates
        overviewError={null}
        tracksError={null}
        hasOverview
        hasPage
        overviewLoading={false}
        tracksLoading={false}
        jobsOffline
      />,
    );

    expect(html).toContain("Live job updates are reconnecting");
    expect(html).toContain("track actions remain available");
    expect(html).toContain('role="status"');
  });
});
