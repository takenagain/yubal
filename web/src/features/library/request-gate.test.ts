import { describe, expect, test } from "bun:test";
import { LatestRequestGate } from "./request-gate";

describe("LatestRequestGate", () => {
  test("aborts an older request and rejects its late result", () => {
    const gate = new LatestRequestGate();
    const first = gate.begin();
    const second = gate.begin();

    expect(first.signal.aborted).toBe(true);
    expect(first.isCurrent()).toBe(false);
    expect(second.signal.aborted).toBe(false);
    expect(second.isCurrent()).toBe(true);
  });

  test("keeps overview and track request channels independent", () => {
    const overview = new LatestRequestGate();
    const tracks = new LatestRequestGate();
    const overviewRequest = overview.begin();
    const firstTracks = tracks.begin();
    const latestTracks = tracks.begin();

    expect(overviewRequest.isCurrent()).toBe(true);
    expect(firstTracks.isCurrent()).toBe(false);
    expect(latestTracks.isCurrent()).toBe(true);

    overviewRequest.cancel();
    expect(overviewRequest.isCurrent()).toBe(false);
    expect(latestTracks.isCurrent()).toBe(true);
  });
});
