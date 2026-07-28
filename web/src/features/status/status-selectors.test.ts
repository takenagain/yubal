import { describe, expect, test } from "bun:test";
import type { LogEntry } from "@/api/logs";
import {
  selectActivityEntries,
  selectCurrentActivity,
  sessionLogs,
} from "./status-selectors";

function log(overrides: Partial<LogEntry>): LogEntry {
  return {
    entry_type: "default",
    timestamp: "12:00:00",
    level: "INFO",
    message: "",
    phase: null,
    phase_num: null,
    event_type: null,
    current: null,
    total: null,
    status: null,
    stats: null,
    file_path: null,
    file_type: null,
    track_title: null,
    track_artist: null,
    header: null,
    ...overrides,
  };
}

describe("session log selectors", () => {
  test("keeps only entries from the latest playlist header onward", () => {
    const entries = [
      log({ entry_type: "status", message: "old result", status: "success" }),
      log({ entry_type: "header", message: "Old playlist" }),
      log({ entry_type: "phase", message: "Old phase", phase: "downloading" }),
      log({ entry_type: "header", message: "Current playlist" }),
      log({
        entry_type: "phase",
        message: "Extracting current playlist",
        phase: "extracting",
      }),
    ];

    expect(sessionLogs(entries).map((entry) => entry.message)).toEqual([
      "Current playlist",
      "Extracting current playlist",
    ]);
  });

  test("selects the latest current-track progress within the session", () => {
    const entries = [
      log({ entry_type: "header", message: "Current playlist" }),
      log({
        entry_type: "phase",
        message: "Downloading tracks",
        phase: "downloading",
      }),
      log({
        entry_type: "progress",
        event_type: "track_download",
        message: "Artist — First",
        current: 2,
        total: 10,
      }),
      log({
        entry_type: "progress",
        event_type: "track_download",
        message: "Artist — Current",
        current: 3,
        total: 10,
      }),
    ];

    expect(selectCurrentActivity(entries)).toEqual({
      phase: "downloading",
      currentItem: "Artist — Current",
      current: 3,
      total: 10,
    });
  });

  test("falls back to the latest phase message before track progress exists", () => {
    const entries = [
      log({ entry_type: "header", message: "Current playlist" }),
      log({
        entry_type: "phase",
        message: "Extracting metadata",
        phase: "extracting",
      }),
    ];

    expect(selectCurrentActivity(entries)).toEqual({
      phase: "extracting",
      currentItem: "Extracting metadata",
      current: null,
      total: null,
    });
  });

  test("keeps structured activity and warning/error entries only", () => {
    const entries = [
      log({ entry_type: "default", message: "routine debug" }),
      log({ entry_type: "header", message: "Playlist" }),
      log({
        entry_type: "phase",
        message: "Downloading",
        phase: "downloading",
      }),
      log({
        entry_type: "progress",
        event_type: "track_download",
        message: "Track 1",
      }),
      log({
        entry_type: "status",
        status: "success",
        message: "Saved Track 1",
      }),
      log({ entry_type: "stats", message: "Downloads complete" }),
      log({ entry_type: "file", file_type: "audio", message: "Audio saved" }),
      log({
        entry_type: "default",
        level: "WARNING",
        message: "Retrying request",
      }),
      log({
        entry_type: "default",
        level: "ERROR",
        message: "Sanitized failure",
      }),
    ];

    expect(
      selectActivityEntries(entries).map((entry) => entry.message),
    ).toEqual([
      "Playlist",
      "Downloading",
      "Track 1",
      "Saved Track 1",
      "Downloads complete",
      "Audio saved",
      "Retrying request",
      "Sanitized failure",
    ]);
  });

  test("keeps activity only from the latest playlist session", () => {
    const entries = [
      log({ entry_type: "header", message: "Previous playlist" }),
      log({
        entry_type: "status",
        status: "success",
        message: "Previous track",
      }),
      log({
        entry_type: "default",
        level: "WARNING",
        message: "Previous warning",
      }),
      log({ entry_type: "header", message: "Current playlist" }),
      log({
        entry_type: "status",
        status: "success",
        message: "Current track",
      }),
    ];

    expect(
      selectActivityEntries(entries).map((entry) => entry.message),
    ).toEqual(["Current playlist", "Current track"]);
  });
});
