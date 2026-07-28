import { describe, expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import type { CatalogCounts } from "@/api/dashboard";
import { CatalogSummary } from "./catalog-summary";

const counts: CatalogCounts = {
  total: 100,
  unknown: 0,
  missing: 0,
  queued: 0,
  downloaded: 100,
  failed: 0,
  replacing: 0,
};

describe("CatalogSummary", () => {
  test("qualifies readiness when catalog generation was capped", () => {
    const html = renderToStaticMarkup(
      <CatalogSummary counts={counts} maxItems={100} variant="compact" />,
    );

    expect(html).toContain("100 local / 100 cataloged");
    expect(html).toContain("Ready within cap");
    expect(html).toContain("Sync cap 100");
    expect(html).not.toContain("Catalog complete");
  });

  test("shows the cap in the playlist detail summary", () => {
    const html = renderToStaticMarkup(
      <CatalogSummary counts={counts} maxItems={100} variant="detail" />,
    );

    expect(html).toContain("Cataloged");
    expect(html).toContain("Limited to the first 100 tracks");
    expect(html).toContain("The source playlist may contain more");
  });

  test("uses readiness language without claiming the source is complete", () => {
    const html = renderToStaticMarkup(
      <CatalogSummary counts={counts} maxItems={null} variant="compact" />,
    );

    expect(html).toContain("Catalog ready");
    expect(html).not.toContain("complete");
  });
});
