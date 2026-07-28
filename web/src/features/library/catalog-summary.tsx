import type { CatalogCounts } from "@/api/dashboard";

interface CatalogSummaryProps {
  counts: CatalogCounts;
  maxItems: number | null;
  variant: "compact" | "detail";
}

function readiness(counts: CatalogCounts, maxItems: number | null): string {
  const attention = counts.missing + counts.failed + counts.unknown;
  const queued = counts.queued + counts.replacing;
  if (attention > 0) return `${attention} need attention`;
  if (queued > 0) return `${queued} queued`;
  return maxItems === null ? "Catalog ready" : "Ready within cap";
}

export function CatalogSummary({
  counts,
  maxItems,
  variant,
}: CatalogSummaryProps) {
  if (variant === "compact") {
    return (
      <div className="min-w-32 text-sm">
        <p className="font-mono">
          {counts.downloaded} local / {counts.total} cataloged
        </p>
        <p
          className={
            counts.missing + counts.failed + counts.unknown > 0
              ? "text-warning text-xs"
              : "text-success text-xs"
          }
        >
          {readiness(counts, maxItems)}
        </p>
        {maxItems !== null && (
          <p className="text-foreground-500 text-xs">Sync cap {maxItems}</p>
        )}
      </div>
    );
  }

  return (
    <>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Summary value={counts.total} label="Cataloged" />
        <Summary value={counts.downloaded} label="Available locally" />
        <Summary value={counts.missing} label="Missing" />
        <Summary value={counts.failed} label="Failed" />
      </div>
      {maxItems !== null && (
        <p className="bg-warning/10 text-warning mt-3 rounded-lg p-3 text-sm">
          Limited to the first {maxItems} tracks. The source playlist may
          contain more.
        </p>
      )}
    </>
  );
}

function Summary({ value, label }: { value: number; label: string }) {
  return (
    <div className="bg-content1 rounded-lg p-3">
      <strong className="block font-mono text-xl">{value}</strong>
      <span className="text-foreground-500 text-xs">{label}</span>
    </div>
  );
}
